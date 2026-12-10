from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    AIR_QUALITY_CURRENT_VARS,
    AIR_QUALITY_ENDPOINT,
    WEATHER_CURRENT_VARS,
    WEATHER_ENDPOINT,
    dataframe_records,
    fetch_open_meteo_with_metrics,
    ist_today,
    parse_open_meteo_response,
    record_api_metrics,
    replace_table,
    run_sql_statements,
    save_dataframe,
    send_pipeline_alert,
    synchronize_live_readings,
    upsert_table,
)


LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

LIVE_COLUMNS = [
    "observed_at",
    "weather_observed_at",
    "air_quality_observed_at",
    "timestamp_diff_minutes",
    "is_stale_or_mismatched",
    "sync_status",
    "city",
    *WEATHER_CURRENT_VARS,
    *AIR_QUALITY_CURRENT_VARS,
]


def _safe_record_metrics(postgres, metrics):
    try:
        record_api_metrics(postgres, metrics)
    except Exception as exc:
        LOGGER.warning("Could not record live API telemetry: %s", exc)


def fetch_live_readings():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    metrics = []
    try:
        weather_payload, weather_metric = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {
                "current": ",".join(WEATHER_CURRENT_VARS),
                "timezone": "Asia/Kolkata",
            },
            dataset_name="weather_live",
            mode="current",
            dag_id="weather_live_dag",
            task_id="fetch_live_readings",
        )
        metrics.append(weather_metric)
        aq_payload, aq_metric = fetch_open_meteo_with_metrics(
            AIR_QUALITY_ENDPOINT,
            {
                "current": ",".join(AIR_QUALITY_CURRENT_VARS),
                "timezone": "Asia/Kolkata",
            },
            dataset_name="air_quality_live",
            mode="current",
            dag_id="weather_live_dag",
            task_id="fetch_live_readings",
        )
        metrics.append(aq_metric)
    except Exception as exc:
        if getattr(exc, "api_metric", None):
            metrics.append(exc.api_metric)
        _safe_record_metrics(postgres, metrics)
        send_pipeline_alert(
            subject="[Weather Pipeline] Live polling API failure",
            html_content=f"<p>weather_live_dag fetch_live_readings failed: {exc}</p>",
        )
        raise

    _safe_record_metrics(postgres, metrics)

    weather_df = parse_open_meteo_response(weather_payload, WEATHER_CURRENT_VARS, mode="current")
    aq_df = parse_open_meteo_response(aq_payload, AIR_QUALITY_CURRENT_VARS, mode="current")
    synchronized = synchronize_live_readings(weather_df, aq_df)
    if synchronized.empty:
        raise ValueError("Open-Meteo returned no usable live readings")

    replace_table(
        postgres,
        """
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.weather_live_staging;
        CREATE TABLE staging.weather_live_staging (
            observed_at TIMESTAMPTZ NOT NULL,
            weather_observed_at TIMESTAMPTZ NOT NULL,
            air_quality_observed_at TIMESTAMPTZ,
            timestamp_diff_minutes DOUBLE PRECISION,
            is_stale_or_mismatched BOOLEAN NOT NULL,
            sync_status TEXT NOT NULL,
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
        f"INSERT INTO staging.weather_live_staging ({', '.join(LIVE_COLUMNS)}) VALUES %s",
        dataframe_records(synchronized[LIVE_COLUMNS]),
    )
    LOGGER.info(
        "Staged %s live rows; flagged_stale_or_mismatched=%s",
        len(synchronized),
        int(synchronized["is_stale_or_mismatched"].sum()),
    )


def append_to_postgres():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    dataframe = postgres.get_pandas_df(
        f"SELECT {', '.join(LIVE_COLUMNS)} FROM staging.weather_live_staging"
    )
    if dataframe.empty:
        raise ValueError("No live readings staged for PostgreSQL upsert")

    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS weather_live_readings (
            observed_at TIMESTAMPTZ NOT NULL,
            weather_observed_at TIMESTAMPTZ NOT NULL,
            air_quality_observed_at TIMESTAMPTZ,
            timestamp_diff_minutes DOUBLE PRECISION,
            is_stale_or_mismatched BOOLEAN NOT NULL,
            sync_status TEXT NOT NULL,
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
        ALTER TABLE weather_live_readings ADD COLUMN IF NOT EXISTS weather_observed_at TIMESTAMPTZ;
        ALTER TABLE weather_live_readings ADD COLUMN IF NOT EXISTS air_quality_observed_at TIMESTAMPTZ;
        ALTER TABLE weather_live_readings ADD COLUMN IF NOT EXISTS timestamp_diff_minutes DOUBLE PRECISION;
        ALTER TABLE weather_live_readings ADD COLUMN IF NOT EXISTS is_stale_or_mismatched BOOLEAN;
        ALTER TABLE weather_live_readings ADD COLUMN IF NOT EXISTS sync_status TEXT;
        CREATE INDEX IF NOT EXISTS idx_weather_live_readings_city_time
            ON weather_live_readings (city, observed_at DESC);
        """,
        f"""
        INSERT INTO weather_live_readings ({', '.join(LIVE_COLUMNS)})
        VALUES %s
        ON CONFLICT (observed_at, city) DO UPDATE SET
            weather_observed_at = EXCLUDED.weather_observed_at,
            air_quality_observed_at = EXCLUDED.air_quality_observed_at,
            timestamp_diff_minutes = EXCLUDED.timestamp_diff_minutes,
            is_stale_or_mismatched = EXCLUDED.is_stale_or_mismatched,
            sync_status = EXCLUDED.sync_status,
            temperature_2m = EXCLUDED.temperature_2m,
            relative_humidity_2m = EXCLUDED.relative_humidity_2m,
            apparent_temperature = EXCLUDED.apparent_temperature,
            precipitation = EXCLUDED.precipitation,
            wind_speed_10m = EXCLUDED.wind_speed_10m,
            pm2_5 = EXCLUDED.pm2_5,
            pm10 = EXCLUDED.pm10,
            us_aqi = EXCLUDED.us_aqi
        """,
        dataframe_records(dataframe[LIVE_COLUMNS]),
    )
    run_sql_statements(
        postgres,
        ["DELETE FROM weather_live_readings WHERE observed_at < NOW() - INTERVAL '30 days'"],
    )


def export_live_csv():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    today = ist_today()
    select_cols = ", ".join(f"w.{col}" for col in LIVE_COLUMNS)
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
        SELECT {select_cols}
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
