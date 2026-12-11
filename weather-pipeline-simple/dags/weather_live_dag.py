from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    AIR_QUALITY_CURRENT_VARS,
    AIR_QUALITY_ENDPOINT,
    WEATHER_CURRENT_VARS,
    WEATHER_ENDPOINT,
    build_table_alter_statements,
    build_table_create_sql,
    dataframe_records,
    ensure_readonly_analytics_role,
    fetch_open_meteo_with_metrics,
    finalize_api_metric,
    ist_today,
    parse_open_meteo_response,
    read_sql_df,
    record_api_metrics,
    record_pipeline_execution_report,
    replace_table,
    run_sql_statements,
    save_dataframe,
    send_pipeline_alert,
    synchronize_live_readings,
    upsert_table,
    validate_and_clean_live_frame,
)


LOGGER = logging.getLogger(__name__)
CI_MODE = os.environ.get("PIPELINE_CI_MODE", "false").lower() == "true"
LIVE_SCHEDULE = None if CI_MODE else "*/15 * * * *"

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

LIVE_SCHEMA = (
    ("observed_at", "TIMESTAMPTZ NOT NULL"),
    ("weather_observed_at", "TIMESTAMPTZ NOT NULL"),
    ("air_quality_observed_at", "TIMESTAMPTZ"),
    ("timestamp_diff_minutes", "DOUBLE PRECISION"),
    ("is_stale_or_mismatched", "BOOLEAN NOT NULL"),
    ("sync_status", "TEXT NOT NULL"),
    ("invalid_values_count", "INTEGER NOT NULL DEFAULT 0"),
    ("city", "TEXT NOT NULL"),
    *((col, "DOUBLE PRECISION") for col in WEATHER_CURRENT_VARS),
    *((col, "DOUBLE PRECISION") for col in AIR_QUALITY_CURRENT_VARS),
)

LIVE_COLUMNS = [name for name, _ in LIVE_SCHEMA]
LIVE_METRIC_COLUMNS = [*WEATHER_CURRENT_VARS, *AIR_QUALITY_CURRENT_VARS]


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

    try:
        weather_df = parse_open_meteo_response(weather_payload, WEATHER_CURRENT_VARS, mode="current")
        weather_metric = finalize_api_metric(weather_metric, parse_success=True)
        weather_df, w_dups = validate_and_clean_live_frame(weather_df, WEATHER_CURRENT_VARS)
        weather_metric["duplicates_detected"] = int(w_dups)
        weather_metric = finalize_api_metric(weather_metric, validation_success=not weather_df.empty)

        aq_df = parse_open_meteo_response(aq_payload, AIR_QUALITY_CURRENT_VARS, mode="current")
        aq_metric = finalize_api_metric(aq_metric, parse_success=True)
        aq_df, aq_dups = validate_and_clean_live_frame(aq_df, AIR_QUALITY_CURRENT_VARS)
        aq_metric["duplicates_detected"] = int(aq_dups)
        aq_metric = finalize_api_metric(aq_metric, validation_success=not aq_df.empty)
    except Exception as exc:
        weather_metric = finalize_api_metric(weather_metric, parse_success=False, error_reason=str(exc))
        aq_metric = finalize_api_metric(aq_metric, parse_success=False, error_reason=str(exc))
        raise
    finally:
        metrics[:] = [weather_metric, aq_metric]
        _safe_record_metrics(postgres, metrics)

    w_invalid_map = (
        dict(zip(weather_df["city"], weather_df["invalid_values_count"]))
        if not weather_df.empty and "invalid_values_count" in weather_df.columns
        else {}
    )
    aq_invalid_map = (
        dict(zip(aq_df["city"], aq_df["invalid_values_count"]))
        if not aq_df.empty and "invalid_values_count" in aq_df.columns
        else {}
    )

    synchronized = synchronize_live_readings(weather_df, aq_df)
    if synchronized.empty:
        raise ValueError("Open-Meteo returned no usable live readings")
    synchronized["invalid_values_count"] = synchronized["city"].map(
        lambda c: int(w_invalid_map.get(c, 0)) + int(aq_invalid_map.get(c, 0))
    )

    replace_table(
        postgres,
        f"""
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.weather_live_staging;
        {build_table_create_sql("staging.weather_live_staging", LIVE_SCHEMA, ("observed_at", "city"))}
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
    dataframe = read_sql_df(
        postgres,
        f"SELECT {', '.join(LIVE_COLUMNS)} FROM staging.weather_live_staging"
    )
    if dataframe.empty:
        raise ValueError("No live readings staged for PostgreSQL upsert")

    ensure_sql = "\n".join(
        [
            build_table_create_sql("weather_live_readings", LIVE_SCHEMA, ("observed_at", "city")),
            *build_table_alter_statements("weather_live_readings", LIVE_SCHEMA),
            "CREATE INDEX IF NOT EXISTS idx_weather_live_readings_city_time ON weather_live_readings (city, observed_at DESC);",
        ]
    )
    update_cols = [
        "weather_observed_at",
        "air_quality_observed_at",
        "timestamp_diff_minutes",
        "is_stale_or_mismatched",
        "sync_status",
        "invalid_values_count",
        *LIVE_METRIC_COLUMNS,
    ]
    updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in update_cols)
    try:
        upsert_table(
            postgres,
            ensure_sql,
            f"""
            INSERT INTO weather_live_readings ({', '.join(LIVE_COLUMNS)})
            VALUES %s
            ON CONFLICT (observed_at, city) DO UPDATE SET {updates}
            """,
            dataframe_records(dataframe[LIVE_COLUMNS]),
        )
        run_sql_statements(
            postgres,
            [
                "DELETE FROM weather_live_readings WHERE observed_at < NOW() - INTERVAL '30 days'",
                """
                UPDATE pipeline_api_metrics
                SET db_ingestion_success = COALESCE(http_success, FALSE)
                                          AND COALESCE(parse_success, FALSE)
                                          AND COALESCE(validation_success, FALSE),
                    processing_status = CASE
                        WHEN COALESCE(http_success, FALSE)
                         AND COALESCE(parse_success, FALSE)
                         AND COALESCE(validation_success, FALSE)
                        THEN 'SUCCESS'
                        ELSE 'FAILED'
                    END,
                    success = COALESCE(http_success, FALSE)
                              AND COALESCE(parse_success, FALSE)
                              AND COALESCE(validation_success, FALSE)
                WHERE dag_id = 'weather_live_dag'
                  AND recorded_at >= NOW() - INTERVAL '30 minutes'
                  AND db_ingestion_success IS NULL;
                """,
            ],
        )
        record_pipeline_execution_report(
            postgres,
            "weather_live_dag",
            "append_to_postgres",
            "SUCCESS",
            records_processed=len(dataframe),
            details=f"stale_or_mismatched={int(dataframe['is_stale_or_mismatched'].sum())}",
        )
    except Exception as exc:
        try:
            run_sql_statements(
                postgres,
                [
                    """
                    UPDATE pipeline_api_metrics
                    SET db_ingestion_success = FALSE,
                        processing_status = 'FAILED',
                        success = FALSE
                    WHERE dag_id = 'weather_live_dag'
                      AND recorded_at >= NOW() - INTERVAL '30 minutes'
                      AND db_ingestion_success IS NULL;
                    """
                ],
            )
            record_pipeline_execution_report(
                postgres,
                "weather_live_dag",
                "append_to_postgres",
                "FAILED",
                records_processed=0,
                failure_reason=str(exc),
            )
        except Exception:
            LOGGER.exception("Could not record the failed live PostgreSQL ingestion status")
        raise
    ensure_readonly_analytics_role(postgres)


def export_live_csv():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    today = ist_today()
    select_cols = ", ".join(f"w.{col}" for col in LIVE_COLUMNS)
    dataframe = read_sql_df(
        postgres,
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
    schedule_interval=LIVE_SCHEDULE,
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
