"""DAG 02: Load latest Bronze manifest into DuckDB and promote Silver cleaned tables."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

BRONZE_DATASET = Dataset("lake://healthcare/bronze/latest_manifest")
SILVER_DATASET = Dataset("duckdb://healthcare/silver")

default_args = {
    "owner": "healthcare_data_platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _load_and_promote_silver() -> dict[str, int]:
    from healthcare_elt.config import get_settings
    from healthcare_elt.ingestion.runner import load_frames_from_manifest
    from healthcare_elt.storage.duckdb_warehouse import connect, load_bronze_frames, promote_silver

    settings = get_settings()
    manifest_path = settings.healthcare_bronze_dir / "latest_manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing bronze manifest: {manifest_path}")

    _, frames, _ = load_frames_from_manifest(manifest_path)
    conn = connect(settings.healthcare_warehouse_path)
    try:
        counts = load_bronze_frames(conn, frames)
        promote_silver(conn)
    finally:
        conn.close()
    return counts


with DAG(
    dag_id="02_promote_silver",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=[BRONZE_DATASET],
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "medallion", "silver"],
    description="Transactional Bronze -> Silver load with deduplication and type normalization.",
) as dag:
    promote_task = PythonOperator(
        task_id="load_bronze_and_promote_silver",
        python_callable=_load_and_promote_silver,
        outlets=[SILVER_DATASET],
    )
