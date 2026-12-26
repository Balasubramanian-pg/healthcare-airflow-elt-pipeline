"""DuckDB medallion warehouse manager with explicit column loads and transactional swaps."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from healthcare_elt.contracts import IngestionResult, QualityReport, SourceName
from healthcare_elt.transforms.sql_models import GOLD_SQL, SILVER_SQL

logger = logging.getLogger(__name__)

# Explicit column definitions prevent silent positional misalignment from DataFrame drift.
BRONZE_SCHEMAS: dict[SourceName, tuple[str, list[tuple[str, str]]]] = {
    SourceName.HCAI_HOSPICE: (
        "bronze.hcai_hospice",
        [
            ("hospice_type", "VARCHAR"),
            ("demographics", "VARCHAR"),
            ("subgroup_raw", "VARCHAR"),
            ("year", "INTEGER"),
            ("count", "INTEGER"),
            ("_source_file", "VARCHAR"),
            ("_source_md5", "VARCHAR"),
            ("_run_id", "VARCHAR"),
            ("_ingested_at", "VARCHAR"),
            ("_is_synthetic", "BOOLEAN"),
        ],
    ),
    SourceName.OPENFDA_EVENTS: (
        "bronze.openfda_events",
        [
            ("safety_report_id", "VARCHAR"),
            ("receive_date", "VARCHAR"),
            ("serious", "BOOLEAN"),
            ("seriousness_death", "BOOLEAN"),
            ("seriousness_hospitalization", "BOOLEAN"),
            ("seriousness_life_threatening", "BOOLEAN"),
            ("patient_sex", "VARCHAR"),
            ("patient_age", "DOUBLE"),
            ("primary_reaction", "VARCHAR"),
            ("all_reactions_json", "VARCHAR"),
            ("reaction_count", "INTEGER"),
            ("primary_drug", "VARCHAR"),
            ("all_drugs_json", "VARCHAR"),
            ("drug_count", "INTEGER"),
            ("_run_id", "VARCHAR"),
            ("_ingested_at", "VARCHAR"),
            ("_is_synthetic", "BOOLEAN"),
        ],
    ),
    SourceName.OPENFDA_RECALLS: (
        "bronze.openfda_recalls",
        [
            ("recall_number", "VARCHAR"),
            ("status", "VARCHAR"),
            ("classification", "VARCHAR"),
            ("recalling_firm", "VARCHAR"),
            ("product_description", "VARCHAR"),
            ("reason_for_recall", "VARCHAR"),
            ("distribution_pattern", "VARCHAR"),
            ("state", "VARCHAR"),
            ("report_date", "VARCHAR"),
            ("_run_id", "VARCHAR"),
            ("_ingested_at", "VARCHAR"),
            ("_is_synthetic", "BOOLEAN"),
        ],
    ),
    SourceName.CDC_CHRONIC_DISEASE: (
        "bronze.cdc_chronic_disease",
        [
            ("year_start", "DOUBLE"),
            ("year_end", "DOUBLE"),
            ("location_abbr", "VARCHAR"),
            ("location_desc", "VARCHAR"),
            ("topic", "VARCHAR"),
            ("question", "VARCHAR"),
            ("data_value", "DOUBLE"),
            ("data_value_unit", "VARCHAR"),
            ("data_value_type", "VARCHAR"),
            ("stratification_category", "VARCHAR"),
            ("stratification", "VARCHAR"),
            ("_run_id", "VARCHAR"),
            ("_ingested_at", "VARCHAR"),
            ("_is_synthetic", "BOOLEAN"),
        ],
    ),
    SourceName.DISEASE_SH_SURVEILLANCE: (
        "bronze.disease_sh_surveillance",
        [
            ("observation_date", "VARCHAR"),
            ("raw_date", "VARCHAR"),
            ("cumulative_cases", "BIGINT"),
            ("cumulative_deaths", "BIGINT"),
            ("source_system", "VARCHAR"),
            ("_run_id", "VARCHAR"),
            ("_ingested_at", "VARCHAR"),
            ("_is_synthetic", "BOOLEAN"),
        ],
    ),
}


def connect(db_path: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    if not read_only:
        db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path), read_only=read_only)


def initialize_warehouse(conn: duckdb.DuckDBPyConnection) -> None:
    """Create medallion schemas and ops audit tables idempotently."""
    for schema in ("ops", "bronze", "silver", "gold"):
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
            run_id VARCHAR PRIMARY KEY,
            status VARCHAR NOT NULL,
            started_at TIMESTAMPTZ NOT NULL,
            completed_at TIMESTAMPTZ,
            has_synthetic_data BOOLEAN NOT NULL DEFAULT FALSE,
            source_counts_json VARCHAR NOT NULL DEFAULT '{}',
            quality_passed BOOLEAN NOT NULL DEFAULT FALSE,
            notes VARCHAR
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.quality_checks (
            run_id VARCHAR NOT NULL,
            check_name VARCHAR NOT NULL,
            table_name VARCHAR NOT NULL,
            severity VARCHAR NOT NULL,
            passed BOOLEAN NOT NULL,
            observed_value VARCHAR,
            expected VARCHAR NOT NULL,
            message VARCHAR NOT NULL,
            checked_at TIMESTAMPTZ NOT NULL
        );
        """
    )
    for table_name, columns in BRONZE_SCHEMAS.values():
        col_ddl = ", ".join(f"{name} {dtype}" for name, dtype in columns)
        conn.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({col_ddl});")


def load_bronze_frames(
    conn: duckdb.DuckDBPyConnection,
    frames: dict[SourceName, pd.DataFrame],
) -> dict[str, int]:
    """Load bronze DataFrames atomically using explicit column lists inside a transaction."""
    initialize_warehouse(conn)
    counts: dict[str, int] = {}
    conn.execute("BEGIN TRANSACTION;")
    try:
        for source, df in frames.items():
            table_name, columns = BRONZE_SCHEMAS[source]
            col_names = [name for name, _ in columns]
            missing = set(col_names) - set(df.columns)
            if missing:
                raise ValueError(f"Frame for {source.value} missing columns: {sorted(missing)}")

            ordered = df[col_names].copy()
            temp_view = f"__tmp_{source.value}"
            conn.register(temp_view, ordered)
            try:
                conn.execute(f"DELETE FROM {table_name};")
                select_expr = ", ".join(
                    f"CAST({name} AS {dtype}) AS {name}" for name, dtype in columns
                )
                col_list = ", ".join(col_names)
                conn.execute(
                    f"INSERT INTO {table_name} ({col_list}) SELECT {select_expr} FROM {temp_view};"
                )
            finally:
                conn.unregister(temp_view)
            counts[source.value] = len(ordered)
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise
    logger.info("Loaded bronze tables into DuckDB", extra={"counts": counts})
    return counts


def promote_silver(conn: duckdb.DuckDBPyConnection) -> None:
    """Build all Silver tables from Bronze inside a single transaction."""
    initialize_warehouse(conn)
    conn.execute("BEGIN TRANSACTION;")
    try:
        for stmt in SILVER_SQL:
            conn.execute(stmt)
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise
    logger.info("Promoted Silver layer tables")


def build_gold_marts(conn: duckdb.DuckDBPyConnection) -> None:
    """Build all Gold analytical marts from Silver inside a single transaction."""
    initialize_warehouse(conn)
    conn.execute("BEGIN TRANSACTION;")
    try:
        for stmt in GOLD_SQL:
            conn.execute(stmt)
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise
    logger.info("Built Gold analytical marts")


def record_pipeline_run(
    conn: duckdb.DuckDBPyConnection,
    run_id: str,
    status: str,
    started_at: datetime,
    results: list[IngestionResult],
    quality_report: QualityReport | None = None,
    notes: str | None = None,
) -> None:
    """Persist run lineage and data quality check outcomes to ops schema."""
    initialize_warehouse(conn)
    completed_at = datetime.now(timezone.utc)
    has_synthetic = any(r.is_synthetic for r in results)
    source_counts = {r.source.value: r.row_count for r in results}
    quality_passed = quality_report.passed if quality_report is not None else False

    conn.execute(
        """
        INSERT OR REPLACE INTO ops.pipeline_runs
            (run_id, status, started_at, completed_at, has_synthetic_data, source_counts_json, quality_passed, notes)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?);
        """,
        [
            run_id,
            status,
            started_at,
            completed_at,
            has_synthetic,
            json.dumps(source_counts),
            quality_passed,
            notes,
        ],
    )
    if quality_report is not None:
        conn.execute("DELETE FROM ops.quality_checks WHERE run_id = ?;", [run_id])
        for chk in quality_report.checks:
            conn.execute(
                """
                INSERT INTO ops.quality_checks
                    (run_id, check_name, table_name, severity, passed, observed_value, expected, message, checked_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    run_id,
                    chk.check_name,
                    chk.table_name,
                    chk.severity,
                    chk.passed,
                    str(chk.observed_value),
                    chk.expected,
                    chk.message,
                    chk.checked_at,
                ],
            )
