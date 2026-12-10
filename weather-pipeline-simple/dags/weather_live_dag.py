from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    AIR_QUALITY_CURRENT_VARS,
    AIR_QUALITY_ENDPOINT,
    WEATHER_CURRENT_VARS,
    WEATHER_ENDPOINT,
    dataframe_records,
    fetch_open_meteo_json,
    ist_today,
    parse_open_meteo_response,
    replace_table,
    run_sql_statements,
    save_dataframe,
    upsert_table,
)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def fetch_live_readings():
    weather_payload = fetch_open_meteo_json(
        WEATHER_ENDPOINT,
        {
            "current": ",".join(WEATHER_CURRENT_VARS),
            "timezone": "Asia/Kolkata",
        },
    )
    aq_payload = fetch_open_meteo_json(
        AIR_QUALITY_ENDPOINT,
        {
            "current": ",".join(AIR_QUALITY_CURRENT_VARS),
            "timezone": "Asia/Kolkata",
        },
    )

    weather_df = parse_open_meteo_response(weather_payload, WEATHER_CURRENT_VARS, mode="current")
    aq_df = parse_open_meteo_response(aq_payload, AIR_QUALITY_CURRENT_VARS, mode="current")
    aq_df = aq_df.drop(columns=["observed_at"])

    merged = pd.merge(weather_df, aq_df, on="city", how="inner")
    if merged.empty:
        raise ValueError("Open-Meteo returned no usable live readings")

    ordered_cols = [
        "observed_at",
        "city",
        *WEATHER_CURRENT_VARS,
        *AIR_QUALITY_CURRENT_VARS,
    ]
    merged = merged[ordered_cols]

    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    replace_table(
        postgres,
        """
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.weather_live_staging;
        CREATE TABLE staging.weather_live_staging (
            observed_at TIMESTAMPTZ NOT NULL,
            city TEXT NOT NULL,
            temperature_2m DOUBLE PRECISION,
            relative_humidity_2m DOUBLE PRECISION,
            apparent_temperature DOUBLE PRECISION,
            precipitation DOUBLE PRECISION,
            wind_speed_10m DOUBLE PRECISION,
            pm2_5 DOUBLE PRECISION,
            pm10 DOUBLE PRECISION,
            us_aqi DOUBLE PRECISION,
            PRIMARY KEY (observed_at, city)
        );
        """,
        """
        INSERT INTO staging.weather_live_staging (
            observed_at, city, temperature_2m, relative_humidity_2m,
            apparent_temperature, precipitation, wind_speed_10m,
            pm2_5, pm10, us_aqi
        ) VALUES %s
        """,
        dataframe_records(merged),
    )


def append_to_postgres():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    dataframe = postgres.get_pandas_df(
        """
        SELECT observed_at, city, temperature_2m, relative_humidity_2m,
               apparent_temperature, precipitation, wind_speed_10m,
               pm2_5, pm10, us_aqi
        FROM staging.weather_live_staging
        """
    )
    if dataframe.empty:
        raise ValueError("No live readings staged for PostgreSQL upsert")

    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS weather_live_readings (
            observed_at TIMESTAMPTZ NOT NULL,
            city TEXT NOT NULL,
            temperature_2m DOUBLE PRECISION,
            relative_humidity_2m DOUBLE PRECISION,
            apparent_temperature DOUBLE PRECISION,
            precipitation DOUBLE PRECISION,
            wind_speed_10m DOUBLE PRECISION,
            pm2_5 DOUBLE PRECISION,
            pm10 DOUBLE PRECISION,
            us_aqi DOUBLE PRECISION,
            PRIMARY KEY (observed_at, city)
        );
        CREATE INDEX IF NOT EXISTS idx_weather_live_readings_city_time
            ON weather_live_readings (city, observed_at DESC);
        """,
        """
        INSERT INTO weather_live_readings (
            observed_at, city, temperature_2m, relative_humidity_2m,
            apparent_temperature, precipitation, wind_speed_10m,
            pm2_5, pm10, us_aqi
        ) VALUES %s
        ON CONFLICT (observed_at, city) DO UPDATE SET
            temperature_2m = EXCLUDED.temperature_2m,
            relative_humidity_2m = EXCLUDED.relative_humidity_2m,
            apparent_temperature = EXCLUDED.apparent_temperature,
            precipitation = EXCLUDED.precipitation,
            wind_speed_10m = EXCLUDED.wind_speed_10m,
            pm2_5 = EXCLUDED.pm2_5,
            pm10 = EXCLUDED.pm10,
            us_aqi = EXCLUDED.us_aqi
        """,
        dataframe_records(dataframe),
    )
    run_sql_statements(
        postgres,
        ["DELETE FROM weather_live_readings WHERE observed_at < NOW() - INTERVAL '30 days'"],
    )


def export_live_csv():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    today = ist_today()
    dataframe = postgres.get_pandas_df(
        f"""
        WITH target_date AS (
            SELECT COALESCE(
                (
                    SELECT MAX((observed_at AT TIME ZONE 'Asia/Kolkata')::date)
                    FROM weather_live_readings
                    WHERE (observed_at AT TIME ZONE 'Asia/Kolkata')::date <= '{today.isoformat()}'::date
                ),
                '{today.isoformat()}'::date
            ) AS export_date
        )
        SELECT w.observed_at, w.city, w.temperature_2m, w.relative_humidity_2m,
               w.apparent_temperature, w.precipitation, w.wind_speed_10m,
               w.pm2_5, w.pm10, w.us_aqi
        FROM weather_live_readings AS w
        CROSS JOIN target_date AS t
        WHERE (w.observed_at AT TIME ZONE 'Asia/Kolkata')::date = t.export_date
        ORDER BY w.observed_at, w.city
        """
    )
    if dataframe.empty:
        raise ValueError("No live readings found for today in weather_live_readings")
    save_dataframe(dataframe, f"live/weather_live_{today}.csv")


with DAG(
    dag_id="weather_live_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["weather", "air-quality", "micro-batch", "live"],
) as dag:
    fetch_live_task = PythonOperator(
        task_id="fetch_live_readings",
        python_callable=fetch_live_readings,
    )
    append_task = PythonOperator(
        task_id="append_to_postgres",
        python_callable=append_to_postgres,
    )
    export_task = PythonOperator(
        task_id="export_live_csv",
        python_callable=export_live_csv,
    )

    fetch_live_task >> append_task >> export_task
