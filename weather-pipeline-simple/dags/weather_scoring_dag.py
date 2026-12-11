from datetime import datetime, timedelta
import logging

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    FEATURE_COLUMNS,
    SCORE_COMPONENT_COLUMNS,
    build_feature_alter_statements,
    build_feature_create_sql,
    compute_kpis_from_frames,
    dataframe_records,
    ensure_city_score_history_schema,
    ensure_readonly_analytics_role,
    ist_now,
    ist_today,
    read_sql_df,
    record_pipeline_execution_report,
    replace_table,
    run_sql_statements,
    save_dataframe,
    score_city_snapshot,
    score_historical_cities,
    send_pipeline_alert,
    upsert_table,
)


LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

DASHBOARD_EXTRA_COLUMNS = (
    ("latitude", "DOUBLE PRECISION"),
    ("longitude", "DOUBLE PRECISION"),
    ("risk_score", "INTEGER"),
    ("risk_category", "TEXT"),
    ("score_status", "TEXT"),
    ("score_confidence", "TEXT"),
    ("contributing_factors", "TEXT"),
)

CITY_SCORE_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS city_risk_scores (
    city TEXT PRIMARY KEY,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    risk_score INTEGER CHECK (risk_score IS NULL OR risk_score BETWEEN 0 AND 9),
    risk_category TEXT NOT NULL,
    score_status TEXT NOT NULL,
    score_confidence TEXT NOT NULL,
    data_completeness_pct DOUBLE PRECISION,
    aqi_points INTEGER,
    pm25_trend_points INTEGER,
    heat_points INTEGER,
    rain_points INTEGER,
    humidity_points INTEGER,
    contributing_factors TEXT NOT NULL,
    aqi_max DOUBLE PRECISION,
    pm25_mean DOUBLE PRECISION,
    apparent_temp_max DOUBLE PRECISION,
    rain_sum_mm DOUBLE PRECISION,
    score_date DATE NOT NULL,
    run_date DATE NOT NULL
);
TRUNCATE TABLE city_risk_scores;
ALTER TABLE city_risk_scores DROP CONSTRAINT IF EXISTS city_risk_scores_risk_score_check;
ALTER TABLE city_risk_scores ALTER COLUMN risk_score DROP NOT NULL;
ALTER TABLE city_risk_scores ADD CONSTRAINT city_risk_scores_risk_score_check
    CHECK (risk_score IS NULL OR risk_score BETWEEN 0 AND 9);
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS risk_category TEXT;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS score_status TEXT;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS score_confidence TEXT;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS data_completeness_pct DOUBLE PRECISION;
ALTER TABLE city_risk_scores ALTER COLUMN data_completeness_pct DROP NOT NULL;
ALTER TABLE city_risk_scores ALTER COLUMN aqi_points DROP NOT NULL;
ALTER TABLE city_risk_scores ALTER COLUMN pm25_trend_points DROP NOT NULL;
ALTER TABLE city_risk_scores ALTER COLUMN heat_points DROP NOT NULL;
ALTER TABLE city_risk_scores ALTER COLUMN rain_points DROP NOT NULL;
ALTER TABLE city_risk_scores ALTER COLUMN humidity_points DROP NOT NULL;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS contributing_factors TEXT;
ALTER TABLE city_risk_scores ADD COLUMN IF NOT EXISTS run_date DATE;
"""


def score_latest_rows():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    latest = read_sql_df(
        postgres,
        """
        SELECT DISTINCT ON (city) *
        FROM weather_features_final
        ORDER BY city, date DESC
        """
    )
    scores = score_city_snapshot(latest)
    cols = [
        "city",
        "latitude",
        "longitude",
        "risk_score",
        "risk_category",
        "score_status",
        "score_confidence",
        "data_completeness_pct",
        *SCORE_COMPONENT_COLUMNS,
        "contributing_factors",
        "aqi_max",
        "pm25_mean",
        "apparent_temp_max",
        "rain_sum_mm",
        "score_date",
        "run_date",
    ]
    replace_table(
        postgres,
        CITY_SCORE_SCHEMA_SQL,
        f"INSERT INTO city_risk_scores ({', '.join(cols)}) VALUES %s",
        dataframe_records(scores[cols]),
    )

    severe_cities = scores[scores["risk_category"] == "Severe"]["city"].tolist()
    if severe_cities:
        send_pipeline_alert(
            subject="[Educational Environmental Alert] Severe Risk Score Detected",
            html_content=(
                f"<p>Educational environmental risk indicator reached Severe (7-9) for: "
                f"<b>{', '.join(severe_cities)}</b>. Not medical or official public health advice.</p>"
            ),
        )
    LOGGER.info("Scored latest city rows=%s severe=%s", len(scores), severe_cities)


def build_latest_snapshot():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    target_cols = ", ".join([*FEATURE_COLUMNS, *(name for name, _ in DASHBOARD_EXTRA_COLUMNS)])
    select_cols = ", ".join(
        [
            *(f"f.{col}" for col in FEATURE_COLUMNS),
            "s.latitude",
            "s.longitude",
            "s.risk_score",
            "s.risk_category",
            "s.score_status",
            "s.score_confidence",
            "s.contributing_factors",
        ]
    )
    run_sql_statements(
        postgres,
        [
            build_feature_create_sql(
                "weather_dashboard_latest",
                primary_key=("city",),
                extra_columns=DASHBOARD_EXTRA_COLUMNS,
            ),
            "TRUNCATE TABLE weather_dashboard_latest",
            "ALTER TABLE weather_dashboard_latest ALTER COLUMN risk_score DROP NOT NULL",
            *build_feature_alter_statements(
                "weather_dashboard_latest", extra_columns=DASHBOARD_EXTRA_COLUMNS
            ),
            f"""
            INSERT INTO weather_dashboard_latest ({target_cols})
            SELECT DISTINCT ON (f.city) {select_cols}
            FROM weather_features_final AS f
            JOIN city_risk_scores AS s USING (city)
            ORDER BY f.city, f.date DESC
            """,
        ],
    )

    snapshot = read_sql_df(
        postgres,
        "SELECT * FROM weather_dashboard_latest ORDER BY risk_score DESC NULLS LAST, city"
    )
    if snapshot.empty:
        raise ValueError("No rows available for weather_dashboard_latest")


def build_top_risk_cities():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    target_cols = ", ".join([*FEATURE_COLUMNS, *(name for name, _ in DASHBOARD_EXTRA_COLUMNS)])
    run_sql_statements(
        postgres,
        [
            build_feature_create_sql(
                "weather_dashboard_top_risk_cities",
                primary_key=("city",),
                extra_columns=DASHBOARD_EXTRA_COLUMNS,
            ),
            "TRUNCATE TABLE weather_dashboard_top_risk_cities",
            "ALTER TABLE weather_dashboard_top_risk_cities ALTER COLUMN risk_score DROP NOT NULL",
            *build_feature_alter_statements(
                "weather_dashboard_top_risk_cities", extra_columns=DASHBOARD_EXTRA_COLUMNS
            ),
            f"""
            INSERT INTO weather_dashboard_top_risk_cities ({target_cols})
            SELECT {target_cols} FROM weather_dashboard_latest
            WHERE score_status = 'OK'
            ORDER BY risk_score DESC, aqi_max DESC NULLS LAST, city
            LIMIT 5
            """,
        ],
    )


def append_score_history():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    ensure_city_score_history_schema(postgres)

    features = read_sql_df(
        postgres,
        "SELECT * FROM weather_features_final ORDER BY city, date"
    )
    history_df = score_historical_cities(features)
    if history_df.empty:
        raise ValueError("No historical feature rows found for city_score_history")

    cols = [
        "observation_date",
        "run_date",
        "city",
        "risk_score",
        "risk_category",
        "score_status",
        "score_confidence",
        "data_completeness_pct",
        *SCORE_COMPONENT_COLUMNS,
        "contributing_factors",
    ]
    upsert_table(
        postgres,
        "SELECT 1;",
        f"""
        INSERT INTO city_score_history ({', '.join(cols)})
        VALUES %s
        ON CONFLICT (observation_date, city) DO UPDATE SET
            run_date = EXCLUDED.run_date,
            risk_score = EXCLUDED.risk_score,
            risk_category = EXCLUDED.risk_category,
            score_status = EXCLUDED.score_status,
            score_confidence = EXCLUDED.score_confidence,
            data_completeness_pct = EXCLUDED.data_completeness_pct,
            aqi_points = EXCLUDED.aqi_points,
            pm25_trend_points = EXCLUDED.pm25_trend_points,
            heat_points = EXCLUDED.heat_points,
            rain_points = EXCLUDED.rain_points,
            humidity_points = EXCLUDED.humidity_points,
            contributing_factors = EXCLUDED.contributing_factors
        """,
        dataframe_records(history_df[cols]),
    )
    LOGGER.info("Upserted historical risk scores rows=%s", len(history_df))


def _count_direct_db_duplicates(postgres):
    checks = [
        ("weather_raw_hourly", "observed_at, city"),
        ("air_quality_raw_hourly", "observed_at, city"),
        ("weather_features_final", "date, city"),
        ("city_score_history", "observation_date, city"),
        ("weather_live_readings", "observed_at, city"),
    ]
    total_dups = 0
    for table, key_cols in checks:
        try:
            df = read_sql_df(
                postgres,
                f"SELECT COALESCE(SUM(cnt - 1), 0) AS dups FROM (SELECT COUNT(*) AS cnt FROM {table} GROUP BY {key_cols} HAVING COUNT(*) > 1) AS sub"
            )
            if df.empty:
                LOGGER.error("Duplicate check returned empty result for %s", table)
                return None
            total_dups += int(df["dups"].iloc[0])
        except Exception as exc:
            LOGGER.error("Duplicate check query failed for %s: %s", table, exc)
            return None
    return total_dups


def compute_pipeline_kpis():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    now = ist_now()
    today = now.date()

    def _safe_query(sql):
        try:
            return read_sql_df(postgres, sql)
        except Exception as exc:
            LOGGER.error("KPI query failed (%s): %s", sql[:60], exc)
            return None

    api_df = _safe_query(
        """
        SELECT recorded_at, dag_id, dataset_name, processing_status, success,
               http_success, parse_success, validation_success, db_ingestion_success
        FROM pipeline_api_metrics
        WHERE recorded_at >= NOW() - INTERVAL '7 days'
        """
    )
    dq_df = _safe_query(
        f"""
        SELECT completeness_pct, duplicate_records_count,
               COALESCE(ingestion_duplicates_detected, 0) AS ingestion_duplicates_detected
        FROM data_quality_reports
        WHERE report_date = '{today.isoformat()}'::date
        """
    )
    if dq_df is not None and dq_df.empty:
        dq_df = _safe_query(
            """
            SELECT completeness_pct, duplicate_records_count,
                   COALESCE(ingestion_duplicates_detected, 0) AS ingestion_duplicates_detected
            FROM data_quality_reports
            ORDER BY report_date DESC
            LIMIT 16
            """
        )
    features_df = _safe_query("SELECT date, city, data_completeness_pct FROM weather_features_final")
    scores_df = _safe_query("SELECT city, risk_score, score_status FROM city_risk_scores")
    live_df = _safe_query("SELECT observed_at, city, is_stale_or_mismatched FROM weather_live_readings WHERE observed_at >= NOW() - INTERVAL '24 hours'")
    db_dups = _count_direct_db_duplicates(postgres)

    kpi_df = compute_kpis_from_frames(
        api_df,
        dq_df,
        features_df,
        scores_df,
        live_df,
        run_date=today,
        db_duplicate_count=db_dups,
        db_duplicate_check_failed=(db_dups is None),
        now_ist=now,
    )
    cols = [
        "run_date",
        "kpi_name",
        "actual_value",
        "target_value",
        "unit",
        "source_table",
        "formula",
        "kpi_status",
    ]
    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS pipeline_kpi_metrics (
            run_date DATE NOT NULL,
            kpi_name TEXT NOT NULL,
            actual_value DOUBLE PRECISION,
            target_value DOUBLE PRECISION NOT NULL,
            unit TEXT NOT NULL,
            source_table TEXT NOT NULL,
            formula TEXT NOT NULL,
            kpi_status TEXT NOT NULL,
            PRIMARY KEY (run_date, kpi_name)
        );
        CREATE INDEX IF NOT EXISTS idx_pipeline_kpi_metrics_date
            ON pipeline_kpi_metrics (run_date DESC);
        """,
        f"""
        INSERT INTO pipeline_kpi_metrics ({', '.join(cols)})
        VALUES %s
        ON CONFLICT (run_date, kpi_name) DO UPDATE SET
            actual_value = EXCLUDED.actual_value,
            target_value = EXCLUDED.target_value,
            unit = EXCLUDED.unit,
            source_table = EXCLUDED.source_table,
            formula = EXCLUDED.formula,
            kpi_status = EXCLUDED.kpi_status
        """,
        dataframe_records(kpi_df[cols]),
    )
    LOGGER.info("Recorded %s KPI metrics for run_date=%s", len(kpi_df), today)
    ensure_readonly_analytics_role(postgres)


def load_and_export():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    today = ist_today()
    scores = read_sql_df(
        postgres,
        "SELECT * FROM city_risk_scores ORDER BY risk_score DESC NULLS LAST, city"
    )
    latest = read_sql_df(
        postgres,
        "SELECT * FROM weather_dashboard_latest ORDER BY risk_score DESC NULLS LAST, city"
    )
    top_risk = read_sql_df(
        postgres,
        "SELECT * FROM weather_dashboard_top_risk_cities ORDER BY risk_score DESC NULLS LAST, city"
    )
    history = read_sql_df(
        postgres,
        "SELECT * FROM city_score_history ORDER BY observation_date DESC, city"
    )
    kpis = read_sql_df(
        postgres,
        f"SELECT * FROM pipeline_kpi_metrics WHERE run_date = '{today.isoformat()}'::date ORDER BY kpi_name"
    )
    if scores.empty or latest.empty or history.empty or kpis.empty:
        raise ValueError("Scoring, history, or KPI tables are empty; check upstream tasks")

    save_dataframe(scores, f"scores/city_scores_{today}.csv")
    save_dataframe(history, f"scores/city_score_history_{today}.csv")
    save_dataframe(latest, f"dashboard/weather_dashboard_latest_{today}.csv")
    if not top_risk.empty:
        save_dataframe(top_risk, f"dashboard/weather_dashboard_top_risk_{today}.csv")
    save_dataframe(kpis, f"kpis/pipeline_kpis_{today}.csv")
    record_pipeline_execution_report(
        postgres,
        "weather_scoring_dag",
        "load_and_export",
        "SUCCESS",
        records_processed=len(scores) + len(history),
        details=f"scores={len(scores)} history={len(history)} kpis={len(kpis)}",
    )


with DAG(
    dag_id="weather_scoring_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["weather", "air-quality", "scoring", "dashboard", "kpis"],
) as dag:
    score_task = PythonOperator(
        task_id="score_latest_rows",
        python_callable=score_latest_rows,
    )
    latest_task = PythonOperator(
        task_id="build_latest_snapshot",
        python_callable=build_latest_snapshot,
    )
    top_risk_task = PythonOperator(
        task_id="build_top_risk_cities",
        python_callable=build_top_risk_cities,
    )
    history_task = PythonOperator(
        task_id="append_score_history",
        python_callable=append_score_history,
    )
    kpis_task = PythonOperator(
        task_id="compute_pipeline_kpis",
        python_callable=compute_pipeline_kpis,
    )
    export_task = PythonOperator(
        task_id="load_and_export",
        python_callable=load_and_export,
    )

    score_task >> latest_task >> top_risk_task >> history_task >> kpis_task >> export_task
