"""Atomic serving snapshot publisher and static JSON exporter for Vercel/CDN frontends."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from healthcare_elt.storage.duckdb_warehouse import connect

logger = logging.getLogger(__name__)

GOLD_EXPORT_TABLES: dict[str, str] = {
    "hospice_trends": "SELECT * FROM gold.agg_hospice_annual_trends ORDER BY year, hospice_type",
    "hospice_demographics": "SELECT * FROM gold.agg_hospice_demographics ORDER BY year, demographics, total_discharges DESC",
    "hospice_counties": "SELECT * FROM gold.agg_hospice_county_utilization ORDER BY total_discharges DESC",
    "hospice_reconciliation": "SELECT * FROM gold.audit_hospice_marginal_reconciliation ORDER BY year, hospice_type",
    "fda_reactions": "SELECT * FROM gold.agg_fda_reactions ORDER BY report_count DESC LIMIT 100",
    "fda_recalls_summary": "SELECT * FROM gold.agg_fda_recalls_by_class ORDER BY total_recalls DESC",
    "cdc_topics": "SELECT * FROM gold.agg_cdc_topic_summary ORDER BY indicator_count DESC, topic",
    "surveillance_daily": "SELECT * FROM gold.agg_surveillance_daily ORDER BY observation_date",
}


def publish_serving_snapshot(warehouse_path: Path, snapshot_path: Path) -> Path:
    """Atomically clone the DuckDB warehouse into a dedicated read-only serving snapshot.

    Decoupling writer (pipeline/Airflow) from reader (FastAPI) eliminates DuckDB
    single-writer file lock contention across containers and concurrent requests.
    """
    if not warehouse_path.exists():
        raise FileNotFoundError(f"Warehouse database not found: {warehouse_path}")

    snapshot_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = snapshot_path.with_suffix(".tmp.duckdb")
    if tmp_path.exists():
        tmp_path.unlink()

    shutil.copy2(warehouse_path, tmp_path)
    os.replace(tmp_path, snapshot_path)
    logger.info(
        "Published atomic read-only DuckDB serving snapshot",
        extra={"source": str(warehouse_path), "snapshot": str(snapshot_path)},
    )
    return snapshot_path


def export_gold_json_bundle(
    warehouse_path: Path,
    export_dir: Path,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Export curated Gold marts as versioned JSON files + manifest for static Vercel/CDN hosting."""
    export_dir.mkdir(parents=True, exist_ok=True)
    generated_at = datetime.now(timezone.utc).isoformat()
    artifacts: dict[str, dict[str, Any]] = {}

    conn = connect(warehouse_path, read_only=True)
    try:
        for name, sql in GOLD_EXPORT_TABLES.items():
            df = conn.execute(sql).df()
            records = json.loads(df.to_json(orient="records", date_format="iso"))
            target = export_dir / f"{name}.json"
            tmp_target = export_dir / f".{name}.json.tmp"
            payload = {
                "dataset": name,
                "run_id": run_id,
                "generated_at": generated_at,
                "row_count": len(records),
                "data": records,
            }
            raw_bytes = json.dumps(payload, indent=2).encode("utf-8")
            tmp_target.write_bytes(raw_bytes)
            os.replace(tmp_target, target)
            artifacts[name] = {
                "file": target.name,
                "row_count": len(records),
                "sha256": hashlib.sha256(raw_bytes).hexdigest(),
                "bytes": len(raw_bytes),
            }
    finally:
        conn.close()

    manifest = {
        "schema_version": "2.0.0",
        "run_id": run_id,
        "generated_at": generated_at,
        "artifacts": artifacts,
    }
    manifest_tmp = export_dir / ".manifest.json.tmp"
    manifest_path = export_dir / "manifest.json"
    manifest_tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    os.replace(manifest_tmp, manifest_path)
    logger.info(
        "Exported Gold JSON bundle for Vercel/CDN consumption",
        extra={"export_dir": str(export_dir), "artifact_count": len(artifacts)},
    )
    return manifest
