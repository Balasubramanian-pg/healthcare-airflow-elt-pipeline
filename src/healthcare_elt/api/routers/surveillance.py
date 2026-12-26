"""Public health surveillance daily incidence endpoints."""

from __future__ import annotations

import duckdb
from fastapi import APIRouter, Depends, Response

from healthcare_elt.api.dependencies import fetch_dicts, get_db, verify_api_key
from healthcare_elt.api.schemas import SurveillanceDailyOut

router = APIRouter(
    prefix="/api/v1/surveillance",
    tags=["surveillance"],
    dependencies=[Depends(verify_api_key)],
)


@router.get(
    "/daily",
    response_model=list[SurveillanceDailyOut],
    summary="Daily surveillance series with LAG()-derived incident cases and deaths",
)
def get_surveillance_daily(
    response: Response,
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> list[SurveillanceDailyOut]:
    response.headers["Cache-Control"] = "public, max-age=300"
    rows = fetch_dicts(
        conn,
        """
        SELECT observation_date, cumulative_cases, cumulative_deaths,
               daily_new_cases, daily_new_deaths, source_system, is_synthetic
        FROM gold.agg_surveillance_daily
        ORDER BY observation_date;
        """,
    )
    return [
        SurveillanceDailyOut(
            **{
                **r,
                "observation_date": r["observation_date"].isoformat(),
            }
        )
        for r in rows
    ]
