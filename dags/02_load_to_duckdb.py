from datetime import datetime, timedelta
import os
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.datasets import Dataset

HEALTHCARE_RAW_DATASET = Dataset("minio://healthcare-raw")
HEALTHCARE_DUCKDB_STG_DATASET = Dataset("duckdb://stg_tables")

default_args = {
    'owner': 'healthcare_data_ops',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=2)
}

def load_data_into_duckdb():
    from include.scripts.duckdb_client import load_staging_data

    hospice_path = 'include/data/staged_hospice_demographics.parquet'
    surveillance_path = 'include/data/staged_surveillance.parquet'
    fda_events_path = 'include/data/staged_fda_events.parquet'
    fda_recalls_path = 'include/data/staged_fda_recalls.parquet'
    cdc_chronic_path = 'include/data/staged_cdc_chronic.parquet'

    hospice_df = pd.read_parquet(hospice_path) if os.path.exists(hospice_path) else pd.DataFrame()
    surveillance_df = pd.read_parquet(surveillance_path) if os.path.exists(surveillance_path) else None
    fda_events_df = pd.read_parquet(fda_events_path) if os.path.exists(fda_events_path) else None
    fda_recalls_df = pd.read_parquet(fda_recalls_path) if os.path.exists(fda_recalls_path) else None
    cdc_chronic_df = pd.read_parquet(cdc_chronic_path) if os.path.exists(cdc_chronic_path) else None

    load_staging_data(hospice_df, surveillance_df, fda_events_df, fda_recalls_df, cdc_chronic_df)
    print("Loaded all multi-source healthcare datasets into DuckDB staging tables.")

with DAG(
    dag_id='02_load_to_duckdb',
    default_args=default_args,
    schedule=[HEALTHCARE_RAW_DATASET],
    catchup=False,
    description='Load staged multi-source healthcare files into DuckDB',
    outlets=[HEALTHCARE_DUCKDB_STG_DATASET]
) as dag:

    load_duckdb_task = PythonOperator(
        task_id='load_staging_to_duckdb',
        python_callable=load_data_into_duckdb
    )
