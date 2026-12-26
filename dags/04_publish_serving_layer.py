"""DAG 04: Atomically publish read-only DuckDB snapshot and static JSON exports for Vercel."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

GOLD_VALIDATED_DATASET = Dataset("duckdb://healthcare/gold_validated")

default_args = {
    "owner": "healthcare_data_platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def _publish_serving_layer() -> dict[str, int]:
    import json

    from healthcare_elt.config import get_settings
    from healthcare_elt.storage.exporter import export_gold_json_bundle, publish_serving_snapshot

    settings = get_settings()
    manifest_path = settings.healthcare_bronze_dir / "latest_manifest.json"
    run_id = None
    if manifest_path.exists():
        run_id = json.loads(manifest_path.read_text(encoding="utf-8")).get("run_id")

    publish_serving_snapshot(settings.healthcare_warehouse_path, settings.healthcare_snapshot_path)
    export_manifest = export_gold_json_bundle(
        settings.healthcare_warehouse_path,
        settings.healthcare_export_dir,
        run_id=run_id,
    )
    return {name: meta["row_count"] for name, meta in export_manifest["artifacts"].items()}


with DAG(
    dag_id="04_publish_serving_layer",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=[GOLD_VALIDATED_DATASET],
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "serving", "fastapi", "vercel"],
    description="Publish atomic read-only DuckDB snapshot for FastAPI and JSON bundle for Vercel/CDN.",
) as dag:
    publish_task = PythonOperator(
        task_id="publish_snapshot_and_json_bundle",
        python_callable=_publish_serving_layer,
    )
