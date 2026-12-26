"""openFDA FAERS pharmacovigilance and drug enforcement recall endpoints."""

from __future__ import annotations

import json

import duckdb
from fastapi import APIRouter, Depends, Query, Response

from healthcare_elt.api.dependencies import fetch_dicts, get_db, verify_api_key
from healthcare_elt.api.schemas import (
    FdaEventOut,
    FdaReactionOut,
    FdaRecallOut,
    FdaRecallSummaryOut,
    PageResponse,
)

router = APIRouter(
    prefix="/api/v1/fda",
    tags=["openfda"],
    dependencies=[Depends(verify_api_key)],
)


@router.get(
    "/reactions",
    response_model=PageResponse[FdaReactionOut],
    summary="Aggregated adverse reactions exploded across ALL reactions per FAERS report",
)
def get_fda_reactions(
    response: Response,
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PageResponse[FdaReactionOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    total = conn.execute("SELECT COUNT(*) FROM gold.agg_fda_reactions;").fetchone()[0]
    rows = fetch_dicts(
        conn,
        """
        SELECT reaction_term, report_count, serious_count, fatal_count,
               hospitalization_count, serious_rate_pct
        FROM gold.agg_fda_reactions
        ORDER BY report_count DESC, serious_count DESC
        LIMIT ? OFFSET ?;
        """,
        [limit, offset],
    )
    return PageResponse(
        items=[FdaReactionOut(**r) for r in rows], total=int(total), limit=limit, offset=offset
    )


@router.get(
    "/events",
    response_model=PageResponse[FdaEventOut],
    summary="Paginated FAERS adverse event reports",
)
def get_fda_events(
    response: Response,
    serious_only: bool = Query(default=False),
    drug: str | None = Query(default=None, max_length=100),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PageResponse[FdaEventOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    clauses, params = [], []
    if serious_only:
        clauses.append("is_serious")
    if drug:
        clauses.append("UPPER(all_drugs_json) LIKE UPPER(?)")
        params.append(f"%{drug.strip()}%")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    total = conn.execute(
        f"SELECT COUNT(*) FROM silver.fda_adverse_events {where};", params
    ).fetchone()[0]
    rows = fetch_dicts(
        conn,
        f"""
        SELECT safety_report_id, receive_date, is_serious, is_fatal, is_hospitalized,
               is_life_threatening, patient_sex, patient_age_years, primary_reaction,
               all_reactions_json, primary_drug, all_drugs_json, is_synthetic
        FROM silver.fda_adverse_events
        {where}
        ORDER BY receive_date DESC NULLS LAST, safety_report_id
        LIMIT ? OFFSET ?;
        """,
        [*params, limit, offset],
    )
    items = [
        FdaEventOut(
            safety_report_id=r["safety_report_id"],
            receive_date=r["receive_date"].isoformat() if r["receive_date"] else None,
            is_serious=bool(r["is_serious"]),
            is_fatal=bool(r["is_fatal"]),
            is_hospitalized=bool(r["is_hospitalized"]),
            is_life_threatening=bool(r["is_life_threatening"]),
            patient_sex=r["patient_sex"],
            patient_age_years=r["patient_age_years"],
            primary_reaction=r["primary_reaction"],
            all_reactions=json.loads(r["all_reactions_json"] or "[]"),
            primary_drug=r["primary_drug"],
            all_drugs=json.loads(r["all_drugs_json"] or "[]"),
            is_synthetic=bool(r["is_synthetic"]),
        )
        for r in rows
    ]
    return PageResponse(items=items, total=int(total), limit=limit, offset=offset)


@router.get(
    "/recalls/summary",
    response_model=list[FdaRecallSummaryOut],
    summary="Drug recall counts grouped by FDA classification",
)
def get_fda_recalls_summary(
    response: Response,
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> list[FdaRecallSummaryOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    rows = fetch_dicts(
        conn,
        """
        SELECT classification, total_recalls, ongoing_recalls, unique_manufacturers
        FROM gold.agg_fda_recalls_by_class
        ORDER BY total_recalls DESC;
        """,
    )
    return [FdaRecallSummaryOut(**r) for r in rows]


@router.get(
    "/recalls",
    response_model=PageResponse[FdaRecallOut],
    summary="Paginated openFDA drug enforcement recalls",
)
def get_fda_recalls(
    response: Response,
    classification: str | None = Query(default=None),
    status: str | None = Query(default=None),
    limit: int = Query(default=25, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PageResponse[FdaRecallOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    clauses, params = [], []
    if classification:
        clauses.append("classification = ?")
        params.append(classification)
    if status:
        clauses.append("status = ?")
        params.append(status)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    total = conn.execute(f"SELECT COUNT(*) FROM silver.fda_recalls {where};", params).fetchone()[0]
    rows = fetch_dicts(
        conn,
        f"""
        SELECT recall_number, status, classification, recalling_firm,
               product_description, reason_for_recall, distribution_pattern,
               state, report_date, is_synthetic
        FROM silver.fda_recalls
        {where}
        ORDER BY report_date DESC NULLS LAST, recall_number
        LIMIT ? OFFSET ?;
        """,
        [*params, limit, offset],
    )
    items = [
        FdaRecallOut(
            **{
                **r,
                "report_date": r["report_date"].isoformat() if r["report_date"] else None,
            }
        )
        for r in rows
    ]
    return PageResponse(items=items, total=int(total), limit=limit, offset=offset)
