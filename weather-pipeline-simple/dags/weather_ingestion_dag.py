from datetime import datetime, timedelta
import logging

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    AIR_QUALITY_ENDPOINT,
    AIR_QUALITY_HOURLY_VARS,
    WEATHER_ENDPOINT,
    WEATHER_HOURLY_VARS,
    build_table_alter_statements,
    build_table_create_sql,
    dataframe_records,
    deduplicate_hourly_frame,
    ensure_readonly_analytics_role,
    fetch_open_meteo_with_metrics,
    finalize_api_metric,
    get_historical_lookback_days,
    ist_today,
    parse_open_meteo_response,
    record_api_metrics,
    record_pipeline_execution_report,
    save_dataframe,
    send_pipeline_alert,
    upsert_table,
)


LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

WEATHER_RAW_SCHEMA = (
    ("observed_at", "TIMESTAMPTZ NOT NULL"),
    ("city", "TEXT NOT NULL"),
    *((col, "DOUBLE PRECISION") for col in WEATHER_HOURLY_VARS),
)

AQ_RAW_SCHEMA = (
    ("observed_at", "TIMESTAMPTZ NOT NULL"),
    ("city", "TEXT NOT NULL"),
    *((col, "DOUBLE PRECISION") for col in AIR_QUALITY_HOURLY_VARS),
)


def _record_metric_safe(metric):
    if not metric:
        return
    try:
        postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
        record_api_metrics(postgres, [metric])
    except Exception as db_exc:
        LOGGER.warning("Could not record API stage telemetry: %s", db_exc)


def _record_failure_metric(metric):
    _record_metric_safe(metric)


def _serialize_metric(metric):
    serialized = dict(metric)
    serialized["recorded_at"] = metric["recorded_at"].isoformat()
    return serialized


def fetch_weather_hourly():
    today = ist_today()
    past_days = get_historical_lookback_days()
    try:
        payload, metric = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {
                "hourly": ",".join(WEATHER_HOURLY_VARS),
                "past_days": past_days,
                "forecast_days": 1,
                "timezone": "Asia/Kolkata",
            },
            dataset_name="weather_hourly",
            mode="hourly",
            dag_id="weather_ingestion_dag",
            task_id="fetch_weather_hourly",
        )
    except Exception as exc:
        _record_failure_metric(getattr(exc, "api_metric", None))
        send_pipeline_alert(
            subject="[Weather Pipeline] Weather API ingestion failure",
            html_content=f"<p>fetch_weather_hourly failed: {exc}</p>",
        )
        raise

    try:
        dataframe = parse_open_meteo_response(payload, WEATHER_HOURLY_VARS, mode="hourly")
        metric = finalize_api_metric(metric, parse_success=True)
    except Exception as exc:
        metric = finalize_api_metric(metric, parse_success=False, error_reason=str(exc))
        _record_failure_metric(metric)
        raise

    dataframe, dup_count = deduplicate_hourly_frame(dataframe)
    metric["duplicates_detected"] = int(dup_count)
    if dataframe.empty:
        metric = finalize_api_metric(metric, validation_success=False, error_reason="No hourly weather rows")
        _record_failure_metric(metric)
        raise ValueError("Open-Meteo returned no hourly weather rows")
    metric = finalize_api_metric(metric, validation_success=True)
    _record_metric_safe(metric)
    csv_path = save_dataframe(dataframe, f"raw/weather_raw_{today}.csv")
    LOGGER.info(
        "Weather ingestion staged rows=%s lookback_days=%s source_duplicates_removed=%s csv=%s",
        len(dataframe),
        past_days,
        dup_count,
        csv_path,
    )
    return {"csv": csv_path, "metric": _serialize_metric(metric), "duplicates": dup_count}


def fetch_air_quality_hourly():
    today = ist_today()
    past_days = get_historical_lookback_days()
    try:
        payload, metric = fetch_open_meteo_with_metrics(
            AIR_QUALITY_ENDPOINT,
            {
                "hourly": ",".join(AIR_QUALITY_HOURLY_VARS),
                "past_days": past_days,
                "forecast_days": 1,
                "timezone": "Asia/Kolkata",
            },
            dataset_name="air_quality_hourly",
            mode="hourly",
            dag_id="weather_ingestion_dag",
            task_id="fetch_air_quality_hourly",
        )
    except Exception as exc:
        _record_failure_metric(getattr(exc, "api_metric", None))
        send_pipeline_alert(
            subject="[Weather Pipeline] Air Quality API ingestion failure",
            html_content=f"<p>fetch_air_quality_hourly failed: {exc}</p>",
        )
        raise

    try:
        dataframe = parse_open_meteo_response(payload, AIR_QUALITY_HOURLY_VARS, mode="hourly")
        metric = finalize_api_metric(metric, parse_success=True)
    except Exception as exc:
        metric = finalize_api_metric(metric, parse_success=False, error_reason=str(exc))
        _record_failure_metric(metric)
        raise

    dataframe, dup_count = deduplicate_hourly_frame(dataframe)
    metric["duplicates_detected"] = int(dup_count)
    if dataframe.empty:
        metric = finalize_api_metric(metric, validation_success=False, error_reason="No hourly air-quality rows")
        _record_failure_metric(metric)
        raise ValueError("Open-Meteo returned no hourly air-quality rows")
    metric = finalize_api_metric(metric, validation_success=True)
    _record_metric_safe(metric)
    csv_path = save_dataframe(dataframe, f"raw/airquality_raw_{today}.csv")
    LOGGER.info(
        "Air-quality ingestion staged rows=%s lookback_days=%s source_duplicates_removed=%s csv=%s",
        len(dataframe),
        past_days,
        dup_count,
        csv_path,
    )
    return {"csv": csv_path, "metric": _serialize_metric(metric), "duplicates": dup_count}


def load_to_postgres(**context):
    ti = context["ti"]
    weather_meta = ti.xcom_pull(task_ids="fetch_weather_hourly")
    aq_meta = ti.xcom_pull(task_ids="fetch_air_quality_hourly")
    if not weather_meta or not aq_meta:
        raise ValueError("Missing staged CSV paths from upstream extraction tasks")

    weather_df = pd.read_csv(weather_meta["csv"])
    weather_df["observed_at"] = pd.to_datetime(weather_df["observed_at"], utc=True)
    for col in WEATHER_HOURLY_VARS:
        weather_df[col] = pd.to_numeric(weather_df[col], errors="coerce")
    weather_df, weather_dups = deduplicate_hourly_frame(weather_df)

    aq_df = pd.read_csv(aq_meta["csv"])
    aq_df["observed_at"] = pd.to_datetime(aq_df["observed_at"], utc=True)
    for col in AIR_QUALITY_HOURLY_VARS:
        aq_df[col] = pd.to_numeric(aq_df[col], errors="coerce")
    aq_df, aq_dups = deduplicate_hourly_frame(aq_df)

    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")

    w_metric = dict(weather_meta["metric"])
    w_metric["duplicates_detected"] = int(weather_meta.get("duplicates", 0)) + int(weather_dups)
    aq_metric = dict(aq_meta["metric"])
    aq_metric["duplicates_detected"] = int(aq_meta.get("duplicates", 0)) + int(aq_dups)

    try:
        w_cols = ["observed_at", "city", *WEATHER_HOURLY_VARS]
        w_updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in WEATHER_HOURLY_VARS)
        w_ensure_sql = "\n".join(
            [
                build_table_create_sql("weather_raw_hourly", WEATHER_RAW_SCHEMA, ("observed_at", "city")),
                *build_table_alter_statements("weather_raw_hourly", WEATHER_RAW_SCHEMA),
                "CREATE INDEX IF NOT EXISTS idx_weather_raw_hourly_city_time ON weather_raw_hourly (city, observed_at DESC);",
            ]
        )
        upsert_table(
            postgres,
            w_ensure_sql,
            f"INSERT INTO weather_raw_hourly ({', '.join(w_cols)}) VALUES %s ON CONFLICT (observed_at, city) DO UPDATE SET {w_updates}",
            dataframe_records(weather_df[w_cols]),
        )
        w_metric = finalize_api_metric(w_metric, db_ingestion_success=True)

        aq_cols = ["observed_at", "city", *AIR_QUALITY_HOURLY_VARS]
        aq_updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in AIR_QUALITY_HOURLY_VARS)
        aq_ensure_sql = "\n".join(
            [
                build_table_create_sql("air_quality_raw_hourly", AQ_RAW_SCHEMA, ("observed_at", "city")),
                *build_table_alter_statements("air_quality_raw_hourly", AQ_RAW_SCHEMA),
                "CREATE INDEX IF NOT EXISTS idx_air_quality_raw_hourly_city_time ON air_quality_raw_hourly (city, observed_at DESC);",
            ]
        )
        upsert_table(
            postgres,
            aq_ensure_sql,
            f"INSERT INTO air_quality_raw_hourly ({', '.join(aq_cols)}) VALUES %s ON CONFLICT (observed_at, city) DO UPDATE SET {aq_updates}",
            dataframe_records(aq_df[aq_cols]),
        )
        aq_metric = finalize_api_metric(aq_metric, db_ingestion_success=True)
    except Exception as exc:
        if w_metric.get("db_ingestion_success") is None:
            w_metric = finalize_api_metric(w_metric, db_ingestion_success=False, error_reason=str(exc))
        if aq_metric.get("db_ingestion_success") is None:
            aq_metric = finalize_api_metric(aq_metric, db_ingestion_success=False, error_reason=str(exc))
        record_api_metrics(postgres, [w_metric, aq_metric])
        record_pipeline_execution_report(
            postgres,
            "weather_ingestion_dag",
            "load_to_postgres",
            "FAILED",
            records_processed=0,
            failure_reason=str(exc),
        )
        raise

    record_api_metrics(postgres, [w_metric, aq_metric])
    record_pipeline_execution_report(
        postgres,
        "weather_ingestion_dag",
        "load_to_postgres",
        "SUCCESS",
        records_processed=len(weather_df) + len(aq_df),
        details=f"weather_rows={len(weather_df)} aq_rows={len(aq_df)} source_dups={w_metric['duplicates_detected'] + aq_metric['duplicates_detected']}",
    )
    ensure_readonly_analytics_role(postgres)
    LOGGER.info(
        "Upserted raw tables weather_rows=%s (dups=%s) aq_rows=%s (dups=%s)",
        len(weather_df),
        w_metric["duplicates_detected"],
        len(aq_df),
        aq_metric["duplicates_detected"],
    )


with DAG(
    dag_id="weather_ingestion_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["weather", "air-quality", "batch", "ingestion"],
) as dag:
    fetch_weather_task = PythonOperator(
        task_id="fetch_weather_hourly",
        python_callable=fetch_weather_hourly,
    )
    fetch_aq_task = PythonOperator(
        task_id="fetch_air_quality_hourly",
        python_callable=fetch_air_quality_hourly,
    )
    load_to_postgres_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    [fetch_weather_task, fetch_aq_task] >> load_to_postgres_task
