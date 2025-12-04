# dags/games_etl_dag.py

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    "owner": "skoggalaliyannage",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="games_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2024, 12, 1),
    schedule_interval="@daily",   # or "@once" if you just want manual
    catchup=False,
    description="ETL pipeline for Steam games dataset using Spark + Postgres",
) as dag:

    create_tables = PostgresOperator(
        task_id="create_tables",
        postgres_conn_id="postgres_default",  # define in Airflow UI
        sql="/sql/create_tables.sql",         # path in Airflow container
    )

    run_spark_etl = BashOperator(
        task_id="run_spark_etl",
        bash_command=(
            "spark-submit "
            "--master spark://spark-master:7077 "
            "--packages org.postgresql:postgresql:42.7.3 "
            "/opt/spark_jobs/etl_games.py"
        ),
    )

    refresh_views = PostgresOperator(
        task_id="refresh_views",
        postgres_conn_id="postgres_default",
        sql="/sql/analytics_views.sql",
    )

    create_tables >> run_spark_etl >> refresh_views
