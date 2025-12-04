from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
}

dag = DAG(
    dag_id="clean_games_pipeline",
    default_args=default_args,
    schedule_interval=None,   # Manual trigger
    start_date=days_ago(1),
    catchup=False,
)

# 1 — Run Spark job (transforms + export CSV)
spark_job = BashOperator(
    task_id="run_spark_cleaning_job",
    bash_command="spark-submit /opt/airflow/dags/spark_clean_games.py",
    dag=dag,
)

# 2 — Load cleaned CSV into PostgreSQL
load_csv_to_postgres = BashOperator(
    task_id="load_csv_postgres",
    bash_command="""
        psql postgresql://skoggalaliyannage:jFZYbLD3NLw8sfiN@postgres:5432/skoggalaliyannage_db \
        -c "\COPY cleaned_games FROM '/opt/airflow/dags/cleaned_games.csv' CSV HEADER;"
    """,
    dag=dag,
)

spark_job >> load_csv_to_postgres
