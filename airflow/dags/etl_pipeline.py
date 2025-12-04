from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 12, 4)
}

with DAG(
    dag_id="games_etl_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False
) as dag:

    extract_raw = BashOperator(
        task_id="extract_raw",
        bash_command="echo 'Extract step — raw data already exists in MinIO'"
    )

    transform_data = BashOperator(
        task_id="transform_data",
        bash_command="""
        spark-submit \
            --master spark://spark-master:7077 \
            /opt/spark-apps/clean_transform.py
        """
    )

    load_to_postgres = BashOperator(
        task_id="load_to_postgres",
        bash_command="""
        psql postgresql://skoggalaliyannage:jFZYbLD3NLw8sfiN@postgres_bd:5432/skoggalaliyannage_db \
        -c "\\copy cleaned_games FROM '/opt/spark-apps/output/cleaned_games.csv' CSV HEADER;"
        """
    )

    extract_raw >> transform_data >> load_to_postgres

