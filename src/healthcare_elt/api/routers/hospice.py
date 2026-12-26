"""California HCAI Hospice Utilization Gold mart endpoints."""

from __future__ import annotations

import duckdb
from fastapi import APIRouter, Depends, Query, Response

from healthcare_elt.api.dependencies import fetch_dicts, get_db, verify_api_key
from healthcare_elt.api.schemas import (
    HospiceCountyOut,
    HospiceDemographicOut,
    HospiceReconciliationOut,
    HospiceTrendOut,
    PageResponse,
)

router = APIRouter(
    prefix="/api/v1/hospice",
    tags=["hospice"],
    dependencies=[Depends(verify_api_key)],
)


@router.get(
    "/trends",
    response_model=list[HospiceTrendOut],
    summary="Annual hospice discharges by type (canonical AgeGroup marginal, no 6x double-counting)",
)
def get_hospice_trends(
    response: Response,
    hospice_type: str | None = Query(default=None, pattern="^(Home|Facility)$"),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> list[HospiceTrendOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    where = "WHERE hospice_type = ?" if hospice_type else ""
    params = [hospice_type] if hospice_type else []
    rows = fetch_dicts(
        conn,
        f"""
        SELECT year, hospice_type, total_discharges, year_total_discharges,
               share_pct, prev_year_discharges, yoy_change_pct
        FROM gold.agg_hospice_annual_trends
        {where}
        ORDER BY year, hospice_type;
        """,
        params,
    )
    return [HospiceTrendOut(**r) for r in rows]


@router.get(
    "/demographics",
    response_model=PageResponse[HospiceDemographicOut],
    summary="Hospice discharges broken down by demographic category and year",
)
def get_hospice_demographics(
    response: Response,
    category: str | None = Query(default=None),
    year: int | None = Query(default=None, ge=2018, le=2030),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PageResponse[HospiceDemographicOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    clauses, params = [], []
    if category:
        clauses.append("demographics = ?")
        params.append(category)
    if year is not None:
        clauses.append("year = ?")
        params.append(year)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    total = conn.execute(
        f"SELECT COUNT(*) FROM gold.agg_hospice_demographics {where};", params
    ).fetchone()[0]
    rows = fetch_dicts(
        conn,
        f"""
        SELECT year, demographics, subgroup, is_unknown_subgroup,
               home_discharges, facility_discharges, total_discharges, share_of_year_pct
        FROM gold.agg_hospice_demographics
        {where}
        ORDER BY year DESC, demographics, total_discharges DESC
        LIMIT ? OFFSET ?;
        """,
        [*params, limit, offset],
    )
    return PageResponse(
        items=[HospiceDemographicOut(**r) for r in rows],
        total=int(total),
        limit=limit,
        offset=offset,
    )


@router.get(
    "/counties",
    response_model=PageResponse[HospiceCountyOut],
    summary="County-level hospice utilization with corrected true annual averages",
)
def get_hospice_counties(
    response: Response,
    search: str | None = Query(default=None, max_length=80),
    include_unknown: bool = Query(default=True),
    limit: int = Query(default=60, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PageResponse[HospiceCountyOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    clauses, params = [], []
    if not include_unknown:
        clauses.append("NOT is_unknown_geography")
    if search:
        clauses.append("LOWER(county_name) LIKE LOWER(?)")
        params.append(f"%{search.strip()}%")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    total = conn.execute(
        f"SELECT COUNT(*) FROM gold.agg_hospice_county_utilization {where};", params
    ).fetchone()[0]
    rows = fetch_dicts(
        conn,
        f"""
        SELECT county_name, is_unknown_geography, home_discharges, facility_discharges,
               total_discharges, years_reported, avg_annual_discharges,
               home_share_pct, statewide_share_pct
        FROM gold.agg_hospice_county_utilization
        {where}
        ORDER BY total_discharges DESC
        LIMIT ? OFFSET ?;
        """,
        [*params, limit, offset],
    )
    return PageResponse(
        items=[HospiceCountyOut(**r) for r in rows],
        total=int(total),
        limit=limit,
        offset=offset,
    )


@router.get(
    "/reconciliation",
    response_model=list[HospiceReconciliationOut],
    summary="Audit proof that all 6 demographic marginals sum identically per year and type",
)
def get_hospice_reconciliation(
    response: Response,
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> list[HospiceReconciliationOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    rows = fetch_dicts(
        conn,
        """
        SELECT year, hospice_type, min_category_total, max_category_total,
               spread, marginal_count, is_reconciled
        FROM gold.audit_hospice_marginal_reconciliation
        ORDER BY year, hospice_type;
        """,
    )
    return [HospiceReconciliationOut(**r) for r in rows]
