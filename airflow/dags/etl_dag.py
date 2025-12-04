from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
):

    extract_load = BashOperator(
        task_id="extract_load",
        bash_command="echo 'Extracting and loading raw data...'"
    )