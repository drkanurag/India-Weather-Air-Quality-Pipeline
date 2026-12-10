from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from pipeline_utils import send_pipeline_alert


def _on_master_failure(context):
    dag_id = context.get("dag").dag_id if context.get("dag") else "weather_master_pipeline_dag"
    task_id = context.get("task_instance").task_id if context.get("task_instance") else "unknown"
    send_pipeline_alert(
        subject=f"[Airflow Alert] {dag_id} failed at {task_id}",
        html_content=(
            f"<p>DAG <b>{dag_id}</b> failed at task <b>{task_id}</b>.</p>"
            f"<p>Error: {context.get('exception')}</p>"
        ),
    )


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "on_failure_callback": _on_master_failure,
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
    trigger_data_quality = TriggerDagRunOperator(
        task_id="trigger_data_quality",
        trigger_dag_id="weather_data_quality_dag",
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

    trigger_ingestion >> trigger_data_quality >> trigger_features >> trigger_scoring
