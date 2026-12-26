"""DAG 01: Extract all five healthcare sources to Hive-partitioned Bronze Parquet (and MinIO)."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

BRONZE_DATASET = Dataset("lake://healthcare/bronze/latest_manifest")

default_args = {
    "owner": "healthcare_data_platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


def _ingest_source(source_key: str, **context) -> str:
    from healthcare_elt.config import get_settings
    from healthcare_elt.ingestion.cdc import extract_cdc_chronic_disease
    from healthcare_elt.ingestion.hcai import extract_hcai_hospice
    from healthcare_elt.ingestion.openfda import extract_openfda_events, extract_openfda_recalls
    from healthcare_elt.ingestion.runner import _maybe_build_object_store, persist_bronze_partition
    from healthcare_elt.ingestion.surveillance import extract_surveillance_timeseries

    settings = get_settings()
    settings.ensure_runtime_dirs()
    run_id = context["run_id"].replace(":", "-").replace("+", "_")
    object_store = _maybe_build_object_store(settings)

    dispatch = {
        "hcai_hospice": lambda: extract_hcai_hospice(settings.healthcare_raw_dir, run_id),
        "openfda_events": lambda: extract_openfda_events(
            run_id,
            limit=settings.fda_events_limit,
            api_key=settings.fda_api_key,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
        "openfda_recalls": lambda: extract_openfda_recalls(
            run_id,
            limit=settings.fda_recalls_limit,
            api_key=settings.fda_api_key,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
        "cdc_chronic_disease": lambda: extract_cdc_chronic_disease(
            run_id,
            limit=settings.cdc_cdi_limit,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
        "disease_sh_surveillance": lambda: extract_surveillance_timeseries(
            run_id,
            timeout=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            allow_mock_fallback=settings.allow_mock_fallback,
        ),
    }

    df, result = dispatch[source_key]()
    persisted = persist_bronze_partition(df, result, settings, object_store=object_store)
    return persisted.model_dump_json()


def _write_manifest(**context) -> str:
    import json
    from datetime import timezone

    from healthcare_elt.config import get_settings
    from healthcare_elt.contracts import IngestionResult

    settings = get_settings()
    ti = context["ti"]
    task_ids = [
        "extract_hcai_hospice",
        "extract_openfda_events",
        "extract_openfda_recalls",
        "extract_cdc_chronic_disease",
        "extract_disease_sh_surveillance",
    ]
    results = [IngestionResult.model_validate_json(ti.xcom_pull(task_ids=tid)) for tid in task_ids]
    run_id = context["run_id"].replace(":", "-").replace("+", "_")
    payload = {
        "run_id": run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "has_synthetic_data": any(r.is_synthetic for r in results),
        "sources": [r.model_dump(mode="json") for r in results],
    }
    manifest_path = settings.healthcare_bronze_dir / f"manifest_{run_id}.json"
    manifest_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    (settings.healthcare_bronze_dir / "latest_manifest.json").write_text(
        json.dumps(payload, indent=2),
        encoding="utf-8",
    )
    return str(manifest_path)


with DAG(
    dag_id="01_ingest_bronze",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "medallion", "bronze", "ingestion"],
    description="Parallel multi-source ingestion into partitioned Bronze Parquet + MinIO.",
) as dag:
    extract_tasks = [
        PythonOperator(
            task_id=f"extract_{src}",
            python_callable=_ingest_source,
            op_kwargs={"source_key": src},
        )
        for src in (
            "hcai_hospice",
            "openfda_events",
            "openfda_recalls",
            "cdc_chronic_disease",
            "disease_sh_surveillance",
        )
    ]

    write_manifest = PythonOperator(
        task_id="write_bronze_manifest",
        python_callable=_write_manifest,
        outlets=[BRONZE_DATASET],
    )

    extract_tasks >> write_manifest
