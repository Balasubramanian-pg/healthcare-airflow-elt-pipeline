"""Health, readiness, and pipeline observability endpoints."""

from __future__ import annotations

import json

import duckdb
from fastapi import APIRouter, Depends, HTTPException, Response, status

from healthcare_elt.api.dependencies import fetch_dicts, get_db, verify_api_key
from healthcare_elt.api.schemas import PipelineMetaResponse, QualityCheckOut
from healthcare_elt.config import Settings, get_settings
from healthcare_elt.storage.duckdb_warehouse import connect

router = APIRouter(tags=["observability"])


@router.get("/healthz", summary="Liveness probe")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz", summary="Readiness probe verifying serving snapshot availability")
def readyz(settings: Settings = Depends(get_settings)) -> dict[str, str]:
    snapshot = settings.healthcare_snapshot_path
    if not snapshot.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Serving snapshot missing",
        )
    conn = connect(snapshot, read_only=True)
    try:
        conn.execute("SELECT 1 FROM gold.agg_hospice_annual_trends LIMIT 1;").fetchone()
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Serving snapshot unhealthy: {exc}",
        ) from exc
    finally:
        conn.close()
    return {"status": "ready"}


@router.get(
    "/api/v1/meta/pipeline",
    response_model=PipelineMetaResponse,
    dependencies=[Depends(verify_api_key)],
    summary="Latest pipeline run lineage, synthetic-data flag, and quality check outcomes",
)
def pipeline_meta(
    response: Response,
    conn: duckdb.DuckDBPyConnection = Depends(get_db),
) -> PipelineMetaResponse:
    response.headers["Cache-Control"] = "public, max-age=60"
    runs = fetch_dicts(
        conn,
        """
        SELECT run_id, status, completed_at, has_synthetic_data, source_counts_json, quality_passed
        FROM ops.pipeline_runs
        ORDER BY completed_at DESC NULLS LAST, started_at DESC
        LIMIT 1;
        """,
    )
    total_hospice = conn.execute(
        "SELECT COALESCE(SUM(total_discharges), 0) FROM gold.agg_hospice_annual_trends;"
    ).fetchone()[0]

    if not runs:
        return PipelineMetaResponse(
            run_id=None,
            status="unknown",
            completed_at=None,
            has_synthetic_data=False,
            quality_passed=False,
            source_counts={},
            quality_checks=[],
            canonical_total_hospice_discharges=int(total_hospice),
        )

    latest = runs[0]
    checks = fetch_dicts(
        conn,
        """
        SELECT check_name, table_name, severity, passed, observed_value, expected, message
        FROM ops.quality_checks
        WHERE run_id = ?
        ORDER BY severity DESC, check_name ASC;
        """,
        [latest["run_id"]],
    )
    return PipelineMetaResponse(
        run_id=latest["run_id"],
        status=latest["status"],
        completed_at=latest["completed_at"].isoformat() if latest["completed_at"] else None,
        has_synthetic_data=bool(latest["has_synthetic_data"]),
        quality_passed=bool(latest["quality_passed"]),
        source_counts=json.loads(latest["source_counts_json"] or "{}"),
        quality_checks=[QualityCheckOut(**c) for c in checks],
        canonical_total_hospice_discharges=int(total_hospice),
    )
