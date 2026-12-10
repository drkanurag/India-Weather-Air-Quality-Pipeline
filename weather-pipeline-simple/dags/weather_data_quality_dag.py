from datetime import datetime, timedelta
import logging

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    AIR_QUALITY_HOURLY_VARS,
    WEATHER_HOURLY_VARS,
    dataframe_records,
    ist_today,
    replace_table,
    save_dataframe,
    send_pipeline_alert,
    upsert_table,
    validate_hourly_dataset,
)


LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

DQ_REPORT_COLS = [
    "report_date",
    "dataset_name",
    "city",
    "total_rows",
    "complete_day_rows",
    "expected_complete_day_rows",
    "completeness_pct",
    "missing_values_count",
    "missing_dates_count",
    "missing_observations_count",
    "duplicate_records_count",
    "ingestion_duplicates_detected",
    "out_of_range_count",
    "invalid_timestamp_count",
    "future_timestamp_count",
    "quality_status",
    "notes",
]


def _latest_ingestion_duplicates(postgres, api_dataset_name):
    try:
        df = postgres.get_pandas_df(
            """
            SELECT COALESCE(duplicates_detected, 0) AS duplicates_detected
            FROM pipeline_api_metrics
            WHERE dataset_name = %s
              AND success = TRUE
            ORDER BY recorded_at DESC
            LIMIT 1
            """,
            parameters=(api_dataset_name,),
        )
        if df.empty:
            return 0
        return int(df["duplicates_detected"].iloc[0] or 0)
    except Exception:
        return 0


def _stage_dq_table(postgres, staging_table, report_df):
    replace_table(
        postgres,
        f"""
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS {staging_table};
        CREATE TABLE {staging_table} (
            report_date DATE NOT NULL,
            dataset_name TEXT NOT NULL,
            city TEXT NOT NULL,
            total_rows INTEGER NOT NULL,
            complete_day_rows INTEGER NOT NULL,
            expected_complete_day_rows INTEGER NOT NULL,
            completeness_pct DOUBLE PRECISION NOT NULL,
            missing_values_count INTEGER NOT NULL,
            missing_dates_count INTEGER NOT NULL DEFAULT 0,
            missing_observations_count INTEGER NOT NULL DEFAULT 0,
            duplicate_records_count INTEGER NOT NULL,
            ingestion_duplicates_detected INTEGER NOT NULL DEFAULT 0,
            out_of_range_count INTEGER NOT NULL,
            invalid_timestamp_count INTEGER NOT NULL,
            future_timestamp_count INTEGER NOT NULL,
            quality_status TEXT NOT NULL,
            notes TEXT,
            PRIMARY KEY (report_date, dataset_name, city)
        );
        """,
        f"INSERT INTO {staging_table} ({', '.join(DQ_REPORT_COLS)}) VALUES %s",
        dataframe_records(report_df[DQ_REPORT_COLS]),
    )


def validate_weather_quality():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    cols = ", ".join(["observed_at", "city", *WEATHER_HOURLY_VARS])
    df = postgres.get_pandas_df(f"SELECT {cols} FROM weather_raw_hourly")
    ingestion_dups = _latest_ingestion_duplicates(postgres, "weather_hourly")
    report_df, summary = validate_hourly_dataset(
        df,
        dataset_name="weather_raw_hourly",
        value_columns=WEATHER_HOURLY_VARS,
        ingestion_duplicates_detected=ingestion_dups,
    )
    _stage_dq_table(postgres, "staging.dq_weather_report", report_df)
    LOGGER.info("Weather DQ summary: %s", summary)
    return summary


def validate_air_quality():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    cols = ", ".join(["observed_at", "city", *AIR_QUALITY_HOURLY_VARS])
    df = postgres.get_pandas_df(f"SELECT {cols} FROM air_quality_raw_hourly")
    ingestion_dups = _latest_ingestion_duplicates(postgres, "air_quality_hourly")
    report_df, summary = validate_hourly_dataset(
        df,
        dataset_name="air_quality_raw_hourly",
        value_columns=AIR_QUALITY_HOURLY_VARS,
        ingestion_duplicates_detected=ingestion_dups,
    )
    _stage_dq_table(postgres, "staging.dq_aq_report", report_df)
    LOGGER.info("Air-quality DQ summary: %s", summary)
    return summary


def evaluate_api_and_build_report(**context):
    ti = context["ti"]
    weather_summary = ti.xcom_pull(task_ids="validate_weather_quality")
    aq_summary = ti.xcom_pull(task_ids="validate_air_quality")
    if not weather_summary or not aq_summary:
        raise ValueError("Missing upstream data quality validation summaries")

    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    weather_report = postgres.get_pandas_df("SELECT * FROM staging.dq_weather_report")
    aq_report = postgres.get_pandas_df("SELECT * FROM staging.dq_aq_report")
    combined = pd.concat([weather_report, aq_report], ignore_index=True)
    combined["report_date"] = pd.to_datetime(combined["report_date"]).dt.date

    try:
        api_df = postgres.get_pandas_df(
            """
            SELECT success
            FROM pipeline_api_metrics
            WHERE recorded_at >= NOW() - INTERVAL '7 days'
            """
        )
        api_success_rate = round(float(api_df["success"].astype(bool).mean() * 100.0), 2) if not api_df.empty else None
    except Exception:
        api_success_rate = None

    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS data_quality_reports (
            report_date DATE NOT NULL,
            dataset_name TEXT NOT NULL,
            city TEXT NOT NULL,
            total_rows INTEGER NOT NULL,
            complete_day_rows INTEGER NOT NULL,
            expected_complete_day_rows INTEGER NOT NULL,
            completeness_pct DOUBLE PRECISION NOT NULL,
            missing_values_count INTEGER NOT NULL,
            missing_dates_count INTEGER NOT NULL DEFAULT 0,
            missing_observations_count INTEGER NOT NULL DEFAULT 0,
            duplicate_records_count INTEGER NOT NULL,
            ingestion_duplicates_detected INTEGER NOT NULL DEFAULT 0,
            out_of_range_count INTEGER NOT NULL,
            invalid_timestamp_count INTEGER NOT NULL,
            future_timestamp_count INTEGER NOT NULL,
            quality_status TEXT NOT NULL,
            notes TEXT,
            PRIMARY KEY (report_date, dataset_name, city)
        );
        ALTER TABLE data_quality_reports ADD COLUMN IF NOT EXISTS missing_dates_count INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE data_quality_reports ADD COLUMN IF NOT EXISTS missing_observations_count INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE data_quality_reports ADD COLUMN IF NOT EXISTS ingestion_duplicates_detected INTEGER NOT NULL DEFAULT 0;
        CREATE INDEX IF NOT EXISTS idx_data_quality_reports_status
            ON data_quality_reports (report_date DESC, quality_status);
        """,
        f"""
        INSERT INTO data_quality_reports ({', '.join(DQ_REPORT_COLS)})
        VALUES %s
        ON CONFLICT (report_date, dataset_name, city) DO UPDATE SET
            total_rows = EXCLUDED.total_rows,
            complete_day_rows = EXCLUDED.complete_day_rows,
            expected_complete_day_rows = EXCLUDED.expected_complete_day_rows,
            completeness_pct = EXCLUDED.completeness_pct,
            missing_values_count = EXCLUDED.missing_values_count,
            missing_dates_count = EXCLUDED.missing_dates_count,
            missing_observations_count = EXCLUDED.missing_observations_count,
            duplicate_records_count = EXCLUDED.duplicate_records_count,
            ingestion_duplicates_detected = EXCLUDED.ingestion_duplicates_detected,
            out_of_range_count = EXCLUDED.out_of_range_count,
            invalid_timestamp_count = EXCLUDED.invalid_timestamp_count,
            future_timestamp_count = EXCLUDED.future_timestamp_count,
            quality_status = EXCLUDED.quality_status,
            notes = EXCLUDED.notes
        """,
        dataframe_records(combined[DQ_REPORT_COLS]),
    )

    export_df = combined.copy()
    export_df["api_success_rate_7d_pct"] = api_success_rate
    today = ist_today()
    csv_path = save_dataframe(export_df, f"quality/data_quality_report_{today}.csv")
    LOGGER.info(
        "Persisted data quality report rows=%s api_success_rate_7d=%s csv=%s",
        len(export_df),
        api_success_rate,
        csv_path,
    )

    overall_status = (
        "CRITICAL_FAIL"
        if "CRITICAL_FAIL" in (weather_summary["quality_status"], aq_summary["quality_status"])
        else (
            "WARN"
            if "WARN" in (weather_summary["quality_status"], aq_summary["quality_status"])
            else "PASS"
        )
    )
    return {
        "overall_status": overall_status,
        "weather_summary": weather_summary,
        "aq_summary": aq_summary,
        "api_success_rate_7d_pct": api_success_rate,
        "csv": csv_path,
    }


def gate_downstream_pipeline(**context):
    ti = context["ti"]
    report = ti.xcom_pull(task_ids="evaluate_api_and_build_report")
    if not report:
        raise ValueError("Missing data quality report summary")

    if report["overall_status"] == "CRITICAL_FAIL":
        message = (
            f"Critical data quality failure detected; blocking feature engineering. "
            f"Weather={report['weather_summary']} AirQuality={report['aq_summary']}"
        )
        send_pipeline_alert(
            subject="[Weather Pipeline] Critical Data Quality Gate Failure",
            html_content=f"<p>{message}</p>",
        )
        raise ValueError(message)

    LOGGER.info("Data quality gate passed with status=%s", report["overall_status"])


with DAG(
    dag_id="weather_data_quality_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["weather", "air-quality", "data-quality"],
) as dag:
    validate_weather_task = PythonOperator(
        task_id="validate_weather_quality",
        python_callable=validate_weather_quality,
    )
    validate_aq_task = PythonOperator(
        task_id="validate_air_quality",
        python_callable=validate_air_quality,
    )
    build_report_task = PythonOperator(
        task_id="evaluate_api_and_build_report",
        python_callable=evaluate_api_and_build_report,
    )
    gate_task = PythonOperator(
        task_id="gate_downstream_pipeline",
        python_callable=gate_downstream_pipeline,
    )

    [validate_weather_task, validate_aq_task] >> build_report_task >> gate_task
