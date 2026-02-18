import sys
from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator


AIRFLOW_HOME = Path("/opt/airflow")

if str(AIRFLOW_HOME)not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))
    
from scripts.bronze_layer import run_bronze_ingestion
from scripts.silver_layer import run_silver_transform
from scripts.gold_layer import run_gold_aggregation
from scripts.load_gold_to_snowflake import load_gold_to_snowflake

default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="traffic_flow_medallion_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 2, 14),
    schedule_interval="*/15 * * * *",
    catchup=False
) as dag:
    
    bronze = PythonOperator(
    task_id="bronze_ingest",
    python_callable=run_bronze_ingestion
    )
    
    silver = PythonOperator(
        task_id = "silver_transform",
        python_callable=run_silver_transform,
    )
    gold = PythonOperator(
        task_id = "gold_aggregate",
        python_callable=run_gold_aggregation,
    )
    snowflake = PythonOperator(
        task_id = "snowflake_connection",
        python_callable=load_gold_to_snowflake,
    )
    
    bronze >> silver >> gold >> snowflake