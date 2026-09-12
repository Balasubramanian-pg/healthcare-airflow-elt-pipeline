from datetime import datetime, timedelta
import os
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.datasets import Dataset

HEALTHCARE_RAW_DATASET = Dataset("minio://healthcare-raw")

default_args = {
    'owner': 'healthcare_data_ops',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=2)
}

def extract_and_stage_hospice_records():
    dataset_path = 'hospice-demographics-18-23-dataset.xlsx'
    if not os.path.exists(dataset_path):
        raise FileNotFoundError(f"Missing hospice dataset: {dataset_path}")
    
    df = pd.read_excel(dataset_path)
    os.makedirs('include/data', exist_ok=True)
    staged_path = 'include/data/staged_hospice_demographics.parquet'
    df.to_parquet(staged_path, index=False)
    print(f"Extracted {len(df)} rows from California HCAI hospice demographics.")

    try:
        from include.scripts.minio_client import upload_dataframe_to_minio
        upload_dataframe_to_minio(df, 'hospice_demographics.csv')
    except Exception as e:
        print(f"MinIO upload skipped (local fallback active): {e}")

def extract_and_stage_fda_events():
    from include.scripts.api_fetcher import fetch_openfda_adverse_events
    df = fetch_openfda_adverse_events(limit=100)
    os.makedirs('include/data', exist_ok=True)
    df.to_parquet('include/data/staged_fda_events.parquet', index=False)
    print(f"openFDA adverse events staged: {len(df)} records.")

def extract_and_stage_fda_recalls():
    from include.scripts.api_fetcher import fetch_openfda_recalls
    df = fetch_openfda_recalls(limit=50)
    os.makedirs('include/data', exist_ok=True)
    df.to_parquet('include/data/staged_fda_recalls.parquet', index=False)
    print(f"openFDA recalls staged: {len(df)} records.")

def extract_and_stage_cdc_indicators():
    from include.scripts.api_fetcher import fetch_cdc_chronic_disease_indicators
    df = fetch_cdc_chronic_disease_indicators(limit=100)
    os.makedirs('include/data', exist_ok=True)
    df.to_parquet('include/data/staged_cdc_chronic.parquet', index=False)
    print(f"CDC chronic disease indicators staged: {len(df)} records.")

def extract_and_stage_surveillance():
    from include.scripts.api_fetcher import fetch_disease_surveillance_data
    df = fetch_disease_surveillance_data()
    os.makedirs('include/data', exist_ok=True)
    staged_path = 'include/data/staged_surveillance.parquet'
    df.to_parquet(staged_path, index=False)
    print(f"Fetched public health surveillance data: {len(df)} records.")

    try:
        from include.scripts.minio_client import upload_dataframe_to_minio
        upload_dataframe_to_minio(df, 'public_health_surveillance.csv')
    except Exception as e:
        print(f"MinIO upload skipped (local fallback active): {e}")

with DAG(
    dag_id='01_ingest_healthcare_data',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Extract healthcare datasets from CA HCAI, openFDA, CDC, and Disease.sh',
    outlets=[HEALTHCARE_RAW_DATASET]
) as dag:

    t1 = PythonOperator(
        task_id='extract_california_hospice_data',
        python_callable=extract_and_stage_hospice_records
    )

    t2 = PythonOperator(
        task_id='extract_openfda_adverse_events',
        python_callable=extract_and_stage_fda_events
    )

    t3 = PythonOperator(
        task_id='extract_openfda_recalls',
        python_callable=extract_and_stage_fda_recalls
    )

    t4 = PythonOperator(
        task_id='extract_cdc_chronic_indicators',
        python_callable=extract_and_stage_cdc_indicators
    )

    t5 = PythonOperator(
        task_id='extract_public_health_surveillance_api',
        python_callable=extract_and_stage_surveillance
    )

    [t1, t2, t3, t4, t5]
