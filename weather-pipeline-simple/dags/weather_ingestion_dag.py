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
    ist_today,
    parse_open_meteo_response,
    record_api_metrics,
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


def _record_failure_metric(metric):
    if not metric:
        return
    try:
        postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
        record_api_metrics(postgres, [metric])
    except Exception as db_exc:
        LOGGER.warning("Could not record failed API metric: %s", db_exc)


def _serialize_metric(metric):
    serialized = dict(metric)
    serialized["recorded_at"] = metric["recorded_at"].isoformat()
    return serialized


def fetch_weather_hourly():
    today = ist_today()
    try:
        payload, metric = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {
                "hourly": ",".join(WEATHER_HOURLY_VARS),
                "past_days": 90,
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

    dataframe = parse_open_meteo_response(payload, WEATHER_HOURLY_VARS, mode="hourly")
    dataframe, dup_count = deduplicate_hourly_frame(dataframe)
    metric["duplicates_detected"] = int(dup_count)
    if dataframe.empty:
        raise ValueError("Open-Meteo returned no hourly weather rows")
    csv_path = save_dataframe(dataframe, f"raw/weather_raw_{today}.csv")
    LOGGER.info(
        "Weather ingestion staged rows=%s duplicates_removed=%s csv=%s",
        len(dataframe),
        dup_count,
        csv_path,
    )
    return {"csv": csv_path, "metric": _serialize_metric(metric), "duplicates": dup_count}


def fetch_air_quality_hourly():
    today = ist_today()
    try:
        payload, metric = fetch_open_meteo_with_metrics(
            AIR_QUALITY_ENDPOINT,
            {
                "hourly": ",".join(AIR_QUALITY_HOURLY_VARS),
                "past_days": 90,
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

    dataframe = parse_open_meteo_response(payload, AIR_QUALITY_HOURLY_VARS, mode="hourly")
    dataframe, dup_count = deduplicate_hourly_frame(dataframe)
    metric["duplicates_detected"] = int(dup_count)
    if dataframe.empty:
        raise ValueError("Open-Meteo returned no hourly air-quality rows")
    csv_path = save_dataframe(dataframe, f"raw/airquality_raw_{today}.csv")
    LOGGER.info(
        "Air-quality ingestion staged rows=%s duplicates_removed=%s csv=%s",
        len(dataframe),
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

    w_metric = dict(weather_meta["metric"])
    w_metric["duplicates_detected"] = int(weather_meta.get("duplicates", 0)) + int(weather_dups)
    aq_metric = dict(aq_meta["metric"])
    aq_metric["duplicates_detected"] = int(aq_meta.get("duplicates", 0)) + int(aq_dups)
    record_api_metrics(postgres, [w_metric, aq_metric])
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
