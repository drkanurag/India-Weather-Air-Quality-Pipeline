from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="weather_master_pipeline_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval="30 0 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["master", "weather", "air-quality"],
) as dag:
    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion",
        trigger_dag_id="weather_ingestion_dag",
        wait_for_completion=True,
        poke_interval=30,
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=30),
    )
    trigger_features = TriggerDagRunOperator(
        task_id="trigger_features",
        trigger_dag_id="weather_features_dag",
        wait_for_completion=True,
        poke_interval=30,
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=30),
    )
    trigger_scoring = TriggerDagRunOperator(
        task_id="trigger_scoring",
        trigger_dag_id="weather_scoring_dag",
        wait_for_completion=True,
        poke_interval=30,
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=30),
    )

    trigger_ingestion >> trigger_features >> trigger_scoring
