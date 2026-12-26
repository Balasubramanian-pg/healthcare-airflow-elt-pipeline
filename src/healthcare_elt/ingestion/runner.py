"""Bronze ingestion orchestrator writing partitioned Parquet and optional MinIO objects."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pandas as pd

from healthcare_elt.config import Settings
from healthcare_elt.contracts import IngestionResult, SourceName
from healthcare_elt.ingestion.cdc import extract_cdc_chronic_disease
from healthcare_elt.ingestion.hcai import extract_hcai_hospice
from healthcare_elt.ingestion.openfda import extract_openfda_events, extract_openfda_recalls
from healthcare_elt.ingestion.surveillance import extract_surveillance_timeseries
from healthcare_elt.storage.object_store import ObjectStoreClient

logger = logging.getLogger(__name__)


def generate_run_id() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{uuid4().hex[:8]}"


def persist_bronze_partition(
    df: pd.DataFrame,
    result: IngestionResult,
    settings: Settings,
    object_store: ObjectStoreClient | None = None,
) -> IngestionResult:
    """Persist a bronze DataFrame as Hive-partitioned Parquet locally and optionally in MinIO."""
    dt = result.fetched_at.strftime("%Y-%m-%d")
    partition_dir = (
        settings.healthcare_bronze_dir
        / result.source.value
        / f"dt={dt}"
        / f"run_id={result.run_id}"
    )
    partition_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = partition_dir / "data.parquet"
    df.to_parquet(parquet_path, index=False, compression="snappy")

    updated = result.model_copy(update={"bronze_path": str(parquet_path)})
    if object_store is not None:
        key = f"bronze/{result.source.value}/dt={dt}/run_id={result.run_id}/data.parquet"
        object_store.upload_parquet(df, key)
        updated = updated.model_copy(update={"object_key": key})

    meta_path = partition_dir / "_metadata.json"
    meta_path.write_text(updated.model_dump_json(indent=2), encoding="utf-8")
    return updated


def _maybe_build_object_store(settings: Settings) -> ObjectStoreClient | None:
    if not settings.minio_enabled:
        return None
    if not settings.minio_access_key or not settings.minio_secret_key:
        raise ValueError("MINIO_ENABLED=true requires MINIO_ACCESS_KEY and MINIO_SECRET_KEY")
    return ObjectStoreClient(
        endpoint=settings.minio_endpoint,
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        bucket=settings.minio_bucket,
        secure=settings.minio_secure,
    )


def run_bronze_ingestion(
    settings: Settings,
    run_id: str | None = None,
) -> tuple[str, dict[SourceName, pd.DataFrame], list[IngestionResult]]:
    """Run all five source connectors and persist Hive-partitioned bronze Parquet artifacts."""
    settings.ensure_runtime_dirs()
    effective_run_id = run_id or generate_run_id()
    object_store = _maybe_build_object_store(settings)

    frames: dict[SourceName, pd.DataFrame] = {}
    results: list[IngestionResult] = []

    extractors = [
        lambda: extract_hcai_hospice(settings.healthcare_raw_dir, effective_run_id),
        lambda: extract_openfda_events(
            effective_run_id,
            limit=settings.fda_events_limit,
            api_key=settings.fda_api_key,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
        lambda: extract_openfda_recalls(
            effective_run_id,
            limit=settings.fda_recalls_limit,
            api_key=settings.fda_api_key,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
        lambda: extract_cdc_chronic_disease(
            effective_run_id,
            limit=settings.cdc_cdi_limit,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
        lambda: extract_surveillance_timeseries(
            effective_run_id,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
    ]

    for fn in extractors:
        df, res = fn()
        res = persist_bronze_partition(df, res, settings, object_store=object_store)
        frames[res.source] = df
        results.append(res)

    manifest_path = settings.healthcare_bronze_dir / f"manifest_{effective_run_id}.json"
    manifest_path.write_text(
        json.dumps(
            {
                "run_id": effective_run_id,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "has_synthetic_data": any(r.is_synthetic for r in results),
                "sources": [r.model_dump(mode="json") for r in results],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    (settings.healthcare_bronze_dir / "latest_manifest.json").write_text(
        manifest_path.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    logger.info("Bronze ingestion manifest written", extra={"path": str(manifest_path)})
    return effective_run_id, frames, results


def load_frames_from_manifest(
    manifest_path: Path,
) -> tuple[str, dict[SourceName, pd.DataFrame], list[IngestionResult]]:
    """Load bronze DataFrames referenced by a manifest JSON (used by downstream Airflow DAGs)."""
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    run_id = payload["run_id"]
    results = [IngestionResult.model_validate(item) for item in payload["sources"]]
    frames: dict[SourceName, pd.DataFrame] = {}
    for res in results:
        if not res.bronze_path:
            raise ValueError(f"Manifest entry for {res.source.value} missing bronze_path")
        frames[res.source] = pd.read_parquet(res.bronze_path)
    return run_id, frames, results
