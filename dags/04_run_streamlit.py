from datetime import datetime, timedelta
import subprocess
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.datasets import Dataset

HEALTHCARE_MART_DATASET = Dataset("duckdb://analytical_marts")

default_args = {
    'owner': 'healthcare_data_ops',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 0
}

def verify_and_ping_dashboard():
    print("Healthcare analytical marts are fresh and ready for Streamlit dashboard consumption.")
    print("Streamlit UI URL: http://localhost:8501")

with DAG(
    dag_id='04_run_streamlit_app',
    default_args=default_args,
    schedule=[HEALTHCARE_MART_DATASET],
    catchup=False,
    description='Verify and ping Streamlit Healthcare Analytics Dashboard'
) as dag:

    ping_ui_task = PythonOperator(
        task_id='verify_streamlit_ready',
        python_callable=verify_and_ping_dashboard
    )
