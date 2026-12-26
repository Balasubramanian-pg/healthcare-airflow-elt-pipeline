"""End-to-end tests validating medallion transformations, bug fixes, and idempotency."""

from __future__ import annotations

import json

from healthcare_elt.storage.duckdb_warehouse import build_gold_marts, connect, promote_silver


def test_hospice_trends_eliminate_6x_double_counting(populated_warehouse) -> None:
    settings, _ = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        total = conn.execute(
            "SELECT SUM(total_discharges) FROM gold.agg_hospice_annual_trends;"
        ).fetchone()[0]
        assert total == 316339

        unreconciled = conn.execute(
            "SELECT COUNT(*) FROM gold.audit_hospice_marginal_reconciliation WHERE NOT is_reconciled;"
        ).fetchone()[0]
        assert unreconciled == 0
    finally:
        conn.close()


def test_county_annual_average_is_not_halved(populated_warehouse) -> None:
    settings, _ = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        row = conn.execute(
            """
            SELECT total_discharges, years_reported, avg_annual_discharges
            FROM gold.agg_hospice_county_utilization
            ORDER BY total_discharges DESC
            LIMIT 1;
            """
        ).fetchone()
        total, years, avg_annual = row
        assert years == 6
        assert abs(avg_annual - round(total / 6.0, 2)) < 0.01

        unknown_row = conn.execute(
            """
            SELECT is_unknown_geography, total_discharges
            FROM gold.agg_hospice_county_utilization
            WHERE county_name = 'Unknown / Unspecified';
            """
        ).fetchone()
        assert unknown_row == (True, 96)
    finally:
        conn.close()


def test_openfda_explodes_all_reactions_not_just_first(populated_warehouse) -> None:
    settings, _ = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        terms = {
            r[0]
            for r in conn.execute("SELECT reaction_term FROM gold.agg_fda_reactions;").fetchall()
        }
        # SYNTH-FAERS-001 has both Dizziness and Dyspnoea (sorted alphabetically in Bronze)
        assert {"Dizziness", "Dyspnoea", "Fatigue"}.issubset(terms)
    finally:
        conn.close()


def test_cdc_summary_separates_incompatible_units(populated_warehouse) -> None:
    settings, _ = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        rows = conn.execute(
            "SELECT topic, data_value_unit FROM gold.agg_cdc_topic_summary ORDER BY topic;"
        ).fetchall()
        assert ("Cardiovascular Disease", "cases per 100,000") in rows
        assert ("Diabetes", "%") in rows
    finally:
        conn.close()


def test_surveillance_computes_positive_daily_deltas(populated_warehouse) -> None:
    settings, _ = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path, read_only=True)
    try:
        rows = conn.execute(
            "SELECT daily_new_cases, daily_new_deaths FROM gold.agg_surveillance_daily ORDER BY observation_date;"
        ).fetchall()
        assert rows[0] == (None, None)
        assert rows[1] == (103802702 - 103784916, 1123991 - 1123836)
    finally:
        conn.close()


def test_transforms_are_idempotent_and_exports_manifest_exists(populated_warehouse) -> None:
    settings, run_id = populated_warehouse
    conn = connect(settings.healthcare_warehouse_path)
    try:
        before = conn.execute("SELECT COUNT(*) FROM gold.fct_hospice_discharges;").fetchone()[0]
        promote_silver(conn)
        build_gold_marts(conn)
        after = conn.execute("SELECT COUNT(*) FROM gold.fct_hospice_discharges;").fetchone()[0]
        assert before == after == 1048
    finally:
        conn.close()

    manifest_path = settings.healthcare_export_dir / "manifest.json"
    assert manifest_path.exists()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["run_id"] == run_id
    assert "hospice_trends" in manifest["artifacts"]
    assert "hospice_reconciliation" in manifest["artifacts"]
