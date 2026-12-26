"""CDC Chronic Disease Indicators endpoints (unit-safe aggregations)."""

from __future__ import annotations

import duckdb
from fastapi import APIRouter, Depends, Query, Response

from healthcare_elt.api.dependencies import fetch_dicts, get_db, verify_api_key
from healthcare_elt.api.schemas import CdcIndicatorOut, CdcTopicSummaryOut, PageResponse

router = APIRouter(
    prefix="/api/v1/cdc",
    tags=["cdc"],
    dependencies=[Depends(verify_api_key)],
)


@router.get(
    "/topics",
    response_model=list[CdcTopicSummaryOut],
    summary="CDC topic summaries partitioned strictly by unit and value type",
)
def get_cdc_topics(
    response: Response,
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> list[CdcTopicSummaryOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    rows = fetch_dicts(
        conn,
        """
        SELECT topic, data_value_unit, data_value_type, indicator_count,
               state_count, avg_value, min_value, max_value
        FROM gold.agg_cdc_topic_summary
        ORDER BY indicator_count DESC, topic;
        """,
    )
    return [CdcTopicSummaryOut(**r) for r in rows]


@router.get(
    "/indicators",
    response_model=PageResponse[CdcIndicatorOut],
    summary="Paginated CDC chronic disease indicators",
)
def get_cdc_indicators(
    response: Response,
    topic: str | None = Query(default=None),
    state: str | None = Query(default=None, min_length=2, max_length=2),
    unit: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PageResponse[CdcIndicatorOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    clauses, params = [], []
    if topic:
        clauses.append("topic = ?")
        params.append(topic)
    if state:
        clauses.append("UPPER(location_abbr) = UPPER(?)")
        params.append(state)
    if unit:
        clauses.append("data_value_unit = ?")
        params.append(unit)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    total = conn.execute(
        f"SELECT COUNT(*) FROM silver.cdc_chronic_disease {where};", params
    ).fetchone()[0]
    rows = fetch_dicts(
        conn,
        f"""
        SELECT year_start, year_end, location_abbr, location_desc, topic, question,
               data_value, data_value_unit, data_value_type, stratification_category,
               stratification, is_synthetic
        FROM silver.cdc_chronic_disease
        {where}
        ORDER BY year_start DESC, location_abbr, topic
        LIMIT ? OFFSET ?;
        """,
        [*params, limit, offset],
    )
    return PageResponse(
        items=[CdcIndicatorOut(**r) for r in rows], total=int(total), limit=limit, offset=offset
    )
