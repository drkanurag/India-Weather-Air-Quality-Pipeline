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
    dataframe_records,
    deduplicate_hourly_frame,
    fetch_open_meteo_with_metrics,
    ist_today,
    parse_open_meteo_response,
    record_api_metrics,
    replace_table,
    save_dataframe,
    send_pipeline_alert,
)


LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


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
                "past_days": 60,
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
                "past_days": 60,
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
    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS weather_raw_hourly (
            observed_at TIMESTAMPTZ NOT NULL,
            city TEXT NOT NULL,
            temperature_2m DOUBLE PRECISION,
            relative_humidity_2m DOUBLE PRECISION,
            apparent_temperature DOUBLE PRECISION,
            precipitation DOUBLE PRECISION,
            wind_speed_10m DOUBLE PRECISION,
            PRIMARY KEY (observed_at, city)
        );
        CREATE INDEX IF NOT EXISTS idx_weather_raw_hourly_city_time
            ON weather_raw_hourly (city, observed_at DESC);
        TRUNCATE TABLE weather_raw_hourly;
        """,
        """
        INSERT INTO weather_raw_hourly
            (observed_at, city, temperature_2m, relative_humidity_2m,
             apparent_temperature, precipitation, wind_speed_10m)
        VALUES %s
        """,
        dataframe_records(weather_df[["observed_at", "city", *WEATHER_HOURLY_VARS]]),
    )
    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS air_quality_raw_hourly (
            observed_at TIMESTAMPTZ NOT NULL,
            city TEXT NOT NULL,
            pm10 DOUBLE PRECISION,
            pm2_5 DOUBLE PRECISION,
            nitrogen_dioxide DOUBLE PRECISION,
            ozone DOUBLE PRECISION,
            us_aqi DOUBLE PRECISION,
            PRIMARY KEY (observed_at, city)
        );
        CREATE INDEX IF NOT EXISTS idx_air_quality_raw_hourly_city_time
            ON air_quality_raw_hourly (city, observed_at DESC);
        TRUNCATE TABLE air_quality_raw_hourly;
        """,
        """
        INSERT INTO air_quality_raw_hourly
            (observed_at, city, pm10, pm2_5, nitrogen_dioxide, ozone, us_aqi)
        VALUES %s
        """,
        dataframe_records(aq_df[["observed_at", "city", *AIR_QUALITY_HOURLY_VARS]]),
    )
    record_api_metrics(postgres, [weather_meta["metric"], aq_meta["metric"]])
    LOGGER.info(
        "Loaded raw tables weather_rows=%s (dups=%s) aq_rows=%s (dups=%s)",
        len(weather_df),
        weather_dups,
        len(aq_df),
        aq_dups,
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
