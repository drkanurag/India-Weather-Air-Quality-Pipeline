from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from pipeline_utils import send_pipeline_alert


LOGGER = logging.getLogger(__name__)
CI_MODE = os.environ.get("PIPELINE_CI_MODE", "false").lower() == "true"
MASTER_SCHEDULE = None if CI_MODE else "30 0 * * *"
MASTER_DAG_DEADLINE_MINUTES = int(os.environ.get("MASTER_DAG_DEADLINE_MINUTES", "30"))
CHILD_DAG_TIMEOUT_MINUTES = int(os.environ.get("MASTER_CHILD_DAG_TIMEOUT_MINUTES", "20"))
if MASTER_DAG_DEADLINE_MINUTES <= 0:
    raise ValueError("MASTER_DAG_DEADLINE_MINUTES must be a positive integer")
if CHILD_DAG_TIMEOUT_MINUTES <= 0:
    raise ValueError("MASTER_CHILD_DAG_TIMEOUT_MINUTES must be a positive integer")


def _on_master_failure(context):
    dag = context.get("dag")
    task_instance = context.get("task_instance")
    dag_id = dag.dag_id if dag else "weather_master_pipeline_dag"
    task_id = task_instance.task_id if task_instance else "unknown"
    child_dag_id = getattr(getattr(task_instance, "task", None), "trigger_dag_id", None)
    child_run_id = (
        task_instance.xcom_pull(task_ids=task_id, key="trigger_run_id")
        if task_instance and child_dag_id
        else None
    )
    LOGGER.error(
        "Master pipeline failed dag=%s run_id=%s task=%s child_dag=%s child_run_id=%s error=%s",
        dag_id,
        task_instance.run_id if task_instance else "unknown",
        task_id,
        child_dag_id or "n/a",
        child_run_id or "not-created",
        context.get("exception"),
    )
    send_pipeline_alert(
        subject=f"[Airflow Alert] {dag_id} failed at {task_id}",
        html_content=(
            f"<p>DAG <b>{dag_id}</b> run <b>{task_instance.run_id if task_instance else 'unknown'}</b> "
            f"failed at task <b>{task_id}</b>.</p>"
            f"<p>Child DAG: <b>{child_dag_id or 'n/a'}</b>, "
            f"child run: <b>{child_run_id or 'not-created'}</b>.</p>"
            f"<p>Error: {context.get('exception')}</p>"
        ),
    )


def _child_dag_run_id(context):
    task_instance = context["task_instance"]
    task = task_instance.task
    return (
        task_instance.xcom_pull(task_ids=task_instance.task_id, key="trigger_run_id")
        or f"{task_instance.run_id}__{task.trigger_dag_id}"
    )


def _log_child_dag_start(context):
    task_instance = context["task_instance"]
    task = task_instance.task
    LOGGER.info(
        "Triggering child DAG=%s run_id=%s from master run_id=%s",
        task.trigger_dag_id,
        _child_dag_run_id(context),
        task_instance.run_id,
    )


def _log_child_dag_success(context):
    task_instance = context["task_instance"]
    task = task_instance.task
    LOGGER.info(
        "Child DAG completed dag=%s run_id=%s master_run_id=%s duration_seconds=%.1f",
        task.trigger_dag_id,
        _child_dag_run_id(context),
        task_instance.run_id,
        task_instance.duration or 0.0,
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
    schedule_interval=MASTER_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=MASTER_DAG_DEADLINE_MINUTES),
    tags=["master", "weather", "air-quality"],
) as dag:
    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion",
        trigger_dag_id="weather_ingestion_dag",
        trigger_run_id="{{ run_id }}__weather_ingestion_dag",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=CHILD_DAG_TIMEOUT_MINUTES),
        retries=0,
        on_execute_callback=_log_child_dag_start,
        on_success_callback=_log_child_dag_success,
    )
    trigger_data_quality = TriggerDagRunOperator(
        task_id="trigger_data_quality",
        trigger_dag_id="weather_data_quality_dag",
        trigger_run_id="{{ run_id }}__weather_data_quality_dag",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=CHILD_DAG_TIMEOUT_MINUTES),
        retries=0,
        on_execute_callback=_log_child_dag_start,
        on_success_callback=_log_child_dag_success,
    )
    trigger_features = TriggerDagRunOperator(
        task_id="trigger_features",
        trigger_dag_id="weather_features_dag",
        trigger_run_id="{{ run_id }}__weather_features_dag",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=CHILD_DAG_TIMEOUT_MINUTES),
        retries=0,
        on_execute_callback=_log_child_dag_start,
        on_success_callback=_log_child_dag_success,
    )
    trigger_scoring = TriggerDagRunOperator(
        task_id="trigger_scoring",
        trigger_dag_id="weather_scoring_dag",
        trigger_run_id="{{ run_id }}__weather_scoring_dag",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=timedelta(minutes=CHILD_DAG_TIMEOUT_MINUTES),
        retries=0,
        on_execute_callback=_log_child_dag_start,
        on_success_callback=_log_child_dag_success,
    )

    trigger_ingestion >> trigger_data_quality >> trigger_features >> trigger_scoring
