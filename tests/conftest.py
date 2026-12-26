"""Shared pytest fixtures building an isolated medallion warehouse from real HCAI data."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from healthcare_elt.config import Settings, get_settings
from healthcare_elt.contracts import SourceName
from healthcare_elt.ingestion.cdc import extract_cdc_chronic_disease
from healthcare_elt.ingestion.hcai import extract_hcai_hospice
from healthcare_elt.ingestion.openfda import extract_openfda_events, extract_openfda_recalls
from healthcare_elt.ingestion.surveillance import extract_surveillance_timeseries
from healthcare_elt.quality.checks import run_quality_checks
from healthcare_elt.storage.duckdb_warehouse import (
    build_gold_marts,
    connect,
    load_bronze_frames,
    promote_silver,
    record_pipeline_run,
)
from healthcare_elt.storage.exporter import export_gold_json_bundle, publish_serving_snapshot

REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_HCAI_DIR = REPO_ROOT / "data" / "raw" / "hcai"


class _FailingSession:
    """Minimal session stub that forces offline synthetic fallback in unit tests."""

    def get(self, *_args, **_kwargs):
        raise ConnectionError("Simulated offline environment")

    def close(self) -> None:
        return None


@pytest.fixture()
def test_settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.setenv("HEALTHCARE_RAW_DIR", str(RAW_HCAI_DIR))
    monkeypatch.setenv("HEALTHCARE_BRONZE_DIR", str(tmp_path / "bronze"))
    monkeypatch.setenv(
        "HEALTHCARE_WAREHOUSE_PATH", str(tmp_path / "warehouse" / "healthcare.duckdb")
    )
    monkeypatch.setenv("HEALTHCARE_SNAPSHOT_PATH", str(tmp_path / "snapshots" / "serving.duckdb"))
    monkeypatch.setenv("HEALTHCARE_EXPORT_DIR", str(tmp_path / "exports" / "v1"))
    monkeypatch.setenv("ALLOW_MOCK_FALLBACK", "true")
    monkeypatch.setenv("MINIO_ENABLED", "false")
    monkeypatch.setenv("CORS_ORIGINS", "http://localhost:3000,https://my-app.vercel.app")
    get_settings.cache_clear()
    settings = get_settings()
    settings.ensure_runtime_dirs()
    yield settings
    get_settings.cache_clear()


@pytest.fixture()
def populated_warehouse(test_settings: Settings) -> tuple[Settings, str]:
    run_id = "test-run-001"
    started_at = datetime.now(timezone.utc)
    failing = _FailingSession()

    df_hospice, res_hospice = extract_hcai_hospice(RAW_HCAI_DIR, run_id)
    df_events, res_events = extract_openfda_events(
        run_id, allow_mock_fallback=True, session=failing
    )
    df_recalls, res_recalls = extract_openfda_recalls(
        run_id, allow_mock_fallback=True, session=failing
    )
    df_cdc, res_cdc = extract_cdc_chronic_disease(run_id, allow_mock_fallback=True, session=failing)
    df_surv, res_surv = extract_surveillance_timeseries(
        run_id, allow_mock_fallback=True, session=failing
    )

    frames = {
        SourceName.HCAI_HOSPICE: df_hospice,
        SourceName.OPENFDA_EVENTS: df_events,
        SourceName.OPENFDA_RECALLS: df_recalls,
        SourceName.CDC_CHRONIC_DISEASE: df_cdc,
        SourceName.DISEASE_SH_SURVEILLANCE: df_surv,
    }
    results = [res_hospice, res_events, res_recalls, res_cdc, res_surv]

    conn = connect(test_settings.healthcare_warehouse_path)
    try:
        load_bronze_frames(conn, frames)
        promote_silver(conn)
        build_gold_marts(conn)
        report = run_quality_checks(conn, run_id)
        record_pipeline_run(conn, run_id, "succeeded", started_at, results, quality_report=report)
    finally:
        conn.close()

    publish_serving_snapshot(
        test_settings.healthcare_warehouse_path, test_settings.healthcare_snapshot_path
    )
    export_gold_json_bundle(
        test_settings.healthcare_warehouse_path,
        test_settings.healthcare_export_dir,
        run_id=run_id,
    )
    return test_settings, run_id
