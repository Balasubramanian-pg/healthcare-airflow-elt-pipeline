"""DAG 03: Build Gold analytical marts and enforce blocking data quality gates."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

SILVER_DATASET = Dataset("duckdb://healthcare/silver")
GOLD_VALIDATED_DATASET = Dataset("duckdb://healthcare/gold_validated")

default_args = {
    "owner": "healthcare_data_platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _build_gold() -> None:
    from healthcare_elt.config import get_settings
    from healthcare_elt.storage.duckdb_warehouse import build_gold_marts, connect

    settings = get_settings()
    conn = connect(settings.healthcare_warehouse_path)
    try:
        build_gold_marts(conn)
    finally:
        conn.close()


def _run_dq_gate() -> None:
    from datetime import timezone

    from healthcare_elt.config import get_settings
    from healthcare_elt.ingestion.runner import load_frames_from_manifest
    from healthcare_elt.quality.checks import run_quality_checks
    from healthcare_elt.storage.duckdb_warehouse import connect, record_pipeline_run

    settings = get_settings()
    manifest_path = settings.healthcare_bronze_dir / "latest_manifest.json"
    run_id, _, results = load_frames_from_manifest(manifest_path)
    started_at = datetime.now(timezone.utc)

    conn = connect(settings.healthcare_warehouse_path)
    try:
        report = run_quality_checks(conn, run_id)
        status = "succeeded" if report.passed else "failed_quality_gate"
        record_pipeline_run(conn, run_id, status, started_at, results, quality_report=report)
    finally:
        conn.close()

    if not report.passed:
        failed = [c.check_name for c in report.checks if not c.passed and c.severity == "error"]
        raise ValueError(f"Data quality gate blocked Gold publish. Failed checks: {failed}")


with DAG(
    dag_id="03_build_gold_marts",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=[SILVER_DATASET],
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "medallion", "gold", "data-quality"],
    description="Build curated Gold dimensional marts and enforce blocking reconciliation DQ gates.",
) as dag:
    build_gold = PythonOperator(
        task_id="build_gold_marts",
        python_callable=_build_gold,
    )

    dq_gate = PythonOperator(
        task_id="validate_gold_quality_gates",
        python_callable=_run_dq_gate,
        outlets=[GOLD_VALIDATED_DATASET],
    )

    build_gold >> dq_gate
