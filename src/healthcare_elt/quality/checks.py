"""Hard data quality gates executed before publishing Gold marts to serving layers."""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import duckdb

from healthcare_elt.contracts import QualityCheckResult, QualityReport

logger = logging.getLogger(__name__)


def _check_scalar(
    conn: duckdb.DuckDBPyConnection,
    *,
    check_name: str,
    table_name: str,
    sql: str,
    predicate,
    expected: str,
    message_ok: str,
    message_fail: str,
    severity: str = "error",
) -> QualityCheckResult:
    observed = conn.execute(sql).fetchone()[0]
    passed = bool(predicate(observed))
    return QualityCheckResult(
        check_name=check_name,
        table_name=table_name,
        severity=severity,
        passed=passed,
        observed_value=observed,
        expected=expected,
        message=message_ok if passed else f"{message_fail} (observed={observed})",
        checked_at=datetime.now(timezone.utc),
    )


def run_quality_checks(conn: duckdb.DuckDBPyConnection, run_id: str) -> QualityReport:
    """Execute structural, domain, reconciliation, and uniqueness checks across Silver & Gold."""
    checks: list[QualityCheckResult] = [
        _check_scalar(
            conn,
            check_name="hospice_non_empty",
            table_name="silver.hospice_demographics",
            sql="SELECT COUNT(*) FROM silver.hospice_demographics;",
            predicate=lambda v: v is not None and v >= 1000,
            expected=">= 1000 rows",
            message_ok="HCAI hospice Silver row count healthy",
            message_fail="HCAI hospice Silver row count unexpectedly low",
        ),
        _check_scalar(
            conn,
            check_name="hospice_no_negative_counts",
            table_name="silver.hospice_demographics",
            sql="SELECT COUNT(*) FROM silver.hospice_demographics WHERE encounter_count < 0;",
            predicate=lambda v: v == 0,
            expected="0 negative rows",
            message_ok="No negative hospice encounter counts",
            message_fail="Negative hospice encounter counts detected",
        ),
        _check_scalar(
            conn,
            check_name="hospice_valid_types",
            table_name="silver.hospice_demographics",
            sql="SELECT COUNT(*) FROM silver.hospice_demographics WHERE hospice_type NOT IN ('Home', 'Facility');",
            predicate=lambda v: v == 0,
            expected="0 invalid hospice_type rows",
            message_ok="All hospice_type values conform to contract",
            message_fail="Unexpected hospice_type values found",
        ),
        _check_scalar(
            conn,
            check_name="hospice_marginal_reconciliation",
            table_name="gold.audit_hospice_marginal_reconciliation",
            sql="SELECT COUNT(*) FROM gold.audit_hospice_marginal_reconciliation WHERE NOT is_reconciled OR marginal_count <> 6;",
            predicate=lambda v: v == 0,
            expected="0 unreconciled (year, hospice_type) groups across 6 demographic marginals",
            message_ok="All 6 demographic marginals reconcile identically per year and hospice type",
            message_fail="Marginal demographic sums do not reconcile",
        ),
        _check_scalar(
            conn,
            check_name="hospice_unknown_geography_flagged",
            table_name="silver.hospice_demographics",
            sql="SELECT COUNT(*) FROM silver.hospice_demographics WHERE demographics = 'PatientCounty' AND is_unknown_subgroup;",
            predicate=lambda v: v >= 0,
            expected="non-negative audit count",
            message_ok="Unknown county rows audited and explicitly flagged",
            message_fail="Failed to audit unknown county rows",
            severity="warning",
        ),
        _check_scalar(
            conn,
            check_name="hospice_annual_trends_no_double_count",
            table_name="gold.agg_hospice_annual_trends",
            sql="""
                SELECT ABS(
                    (SELECT COALESCE(SUM(total_discharges), 0) FROM gold.agg_hospice_annual_trends)
                    - (SELECT COALESCE(SUM(encounter_count), 0) FROM silver.hospice_demographics WHERE demographics = 'AgeGroup')
                );
            """,
            predicate=lambda v: v == 0,
            expected="0 diff between annual trends and single AgeGroup marginal",
            message_ok="Annual hospice trends match canonical AgeGroup marginal without double-counting",
            message_fail="Annual hospice trends diverge from canonical marginal total",
        ),
        _check_scalar(
            conn,
            check_name="fda_events_non_empty",
            table_name="silver.fda_adverse_events",
            sql="SELECT COUNT(*) FROM silver.fda_adverse_events;",
            predicate=lambda v: v is not None and v >= 1,
            expected=">= 1 row",
            message_ok="openFDA events Silver table populated",
            message_fail="openFDA events Silver table is empty",
        ),
        _check_scalar(
            conn,
            check_name="fda_events_unique_id",
            table_name="silver.fda_adverse_events",
            sql="SELECT COUNT(*) - COUNT(DISTINCT safety_report_id) FROM silver.fda_adverse_events;",
            predicate=lambda v: v == 0,
            expected="0 duplicate safety_report_id values",
            message_ok="openFDA safety_report_id primary key unique",
            message_fail="Duplicate safety_report_id rows in Silver",
        ),
        _check_scalar(
            conn,
            check_name="fda_recalls_unique_number",
            table_name="silver.fda_recalls",
            sql="SELECT COUNT(*) - COUNT(DISTINCT recall_number) FROM silver.fda_recalls;",
            predicate=lambda v: v == 0,
            expected="0 duplicate recall_number values",
            message_ok="openFDA recall_number primary key unique",
            message_fail="Duplicate recall_number rows in Silver",
        ),
        _check_scalar(
            conn,
            check_name="cdc_no_unit_mixing_in_gold",
            table_name="gold.agg_cdc_topic_summary",
            sql="""
                SELECT COUNT(*) FROM (
                    SELECT topic, data_value_unit, data_value_type, COUNT(*) AS c
                    FROM gold.agg_cdc_topic_summary
                    GROUP BY topic, data_value_unit, data_value_type
                    HAVING COUNT(*) > 1
                );
            """,
            predicate=lambda v: v == 0,
            expected="0 duplicate (topic, unit, value_type) groups",
            message_ok="CDC topic summary cleanly partitioned by unit and value type",
            message_fail="CDC topic summary has duplicate unit partitions",
        ),
        _check_scalar(
            conn,
            check_name="surveillance_monotonic_cumulative",
            table_name="silver.surveillance_timeseries",
            sql="SELECT COUNT(*) FROM gold.agg_surveillance_daily WHERE daily_new_cases < 0 OR daily_new_deaths < 0;",
            predicate=lambda v: v == 0,
            expected="0 negative daily incidence values",
            message_ok="Surveillance daily incidence values are non-negative",
            message_fail="Negative daily incidence values detected",
        ),
        _check_scalar(
            conn,
            check_name="no_unexpected_synthetic_warning",
            table_name="silver.fda_adverse_events",
            sql="""
                SELECT
                    (SELECT COUNT(*) FROM silver.fda_adverse_events WHERE is_synthetic)
                    + (SELECT COUNT(*) FROM silver.fda_recalls WHERE is_synthetic)
                    + (SELECT COUNT(*) FROM silver.cdc_chronic_disease WHERE is_synthetic)
                    + (SELECT COUNT(*) FROM silver.surveillance_timeseries WHERE is_synthetic);
            """,
            predicate=lambda v: v == 0,
            expected="0 synthetic fallback rows in production",
            message_ok="All ingested records originate from real upstream sources",
            message_fail="Synthetic fallback records detected (development/offline mode)",
            severity="warning",
        ),
    ]

    error_count = sum(1 for c in checks if not c.passed and c.severity == "error")
    warning_count = sum(1 for c in checks if not c.passed and c.severity == "warning")
    passed = error_count == 0

    logger.info(
        "Completed data quality checks",
        extra={
            "run_id": run_id,
            "passed": passed,
            "error_count": error_count,
            "warning_count": warning_count,
            "total_checks": len(checks),
        },
    )
    return QualityReport(
        run_id=run_id,
        passed=passed,
        error_count=error_count,
        warning_count=warning_count,
        checks=checks,
    )
