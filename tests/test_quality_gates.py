"""Negative tests verifying blocking data quality gates catch corrupted data."""

from __future__ import annotations

from healthcare_elt.quality.checks import run_quality_checks
from healthcare_elt.storage.duckdb_warehouse import build_gold_marts, connect, promote_silver


def test_quality_gate_passes_on_clean_warehouse(populated_warehouse) -> None:
    settings, run_id = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        report = run_quality_checks(conn, run_id)
    finally:
        conn.close()
    assert report.passed is True
    assert report.error_count == 0
    # Synthetic fallback was used in test fixture, so the warning check must surface it!
    assert report.warning_count == 1


def test_quality_gate_blocks_unreconciled_marginal_data(populated_warehouse) -> None:
    settings, _ = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path)
    try:
        # Inject subtle corruption into a single demographic marginal cut
        conn.execute(
            """
            UPDATE bronze.hcai_hospice
            SET count = count + 42
            WHERE year = 2023 AND hospice_type = 'Home' AND demographics = 'AgeGroup' AND subgroup_raw = '70 to 89';
            """
        )
        promote_silver(conn)
        build_gold_marts(conn)
        report = run_quality_checks(conn, "corrupted-run")
    finally:
        conn.close()

    assert report.passed is False
    failed = {c.check_name for c in report.checks if not c.passed and c.severity == "error"}
    assert "hospice_marginal_reconciliation" in failed
