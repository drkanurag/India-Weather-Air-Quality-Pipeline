from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from analytics_utils import (
    FORECAST_DAILY_VARS,
    detect_environmental_anomalies,
    forecast_pm25_next_day,
    parse_7d_weather_forecast,
)
from pipeline_utils import (
    WEATHER_ENDPOINT,
    dataframe_records,
    ensure_readonly_analytics_role,
    fetch_open_meteo_with_metrics,
    finalize_api_metric,
    ist_today,
    read_sql_df,
    record_api_metrics,
    record_pipeline_execution_report,
    replace_table,
    save_dataframe,
    upsert_table,
)


LOGGER = logging.getLogger(__name__)
CI_MODE = os.environ.get("PIPELINE_CI_MODE", "false").lower() == "true"
FORECAST_SCHEDULE = None if CI_MODE else "0 1 * * *"

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def fetch_7d_weather_forecast():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    try:
        payload, metric = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {
                "daily": ",".join(FORECAST_DAILY_VARS),
                "forecast_days": 7,
                "timezone": "Asia/Kolkata",
            },
            dataset_name="weather_7d_forecast",
            mode="forecast",
            dag_id="weather_forecast_analytics_dag",
            task_id="fetch_7d_weather_forecast",
        )
    except Exception as exc:
        if getattr(exc, "api_metric", None):
            try:
                record_api_metrics(postgres, [exc.api_metric])
            except Exception:
                LOGGER.exception("Failed to persist Open-Meteo failure telemetry")
        raise
    try:
        forecast_df = parse_7d_weather_forecast(payload)
        metric = finalize_api_metric(metric, parse_success=True, validation_success=not forecast_df.empty)
    except Exception as exc:
        metric = finalize_api_metric(metric, parse_success=False, error_reason=str(exc))
        record_api_metrics(postgres, [metric])
        raise
    cols = [
        "forecast_date",
        "city",
        "latitude",
        "longitude",
        *FORECAST_DAILY_VARS,
        "is_forecast",
        "fetched_at",
    ]
    try:
        replace_table(
            postgres,
            """
            CREATE TABLE IF NOT EXISTS weather_7d_forecast (
                forecast_date DATE NOT NULL,
                city TEXT NOT NULL,
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                temperature_2m_max DOUBLE PRECISION,
                temperature_2m_min DOUBLE PRECISION,
                apparent_temperature_max DOUBLE PRECISION,
                precipitation_sum DOUBLE PRECISION,
                wind_speed_10m_max DOUBLE PRECISION,
                is_forecast BOOLEAN NOT NULL,
                fetched_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (forecast_date, city)
            );
            TRUNCATE TABLE weather_7d_forecast;
            """,
            f"INSERT INTO weather_7d_forecast ({', '.join(cols)}) VALUES %s",
            dataframe_records(forecast_df[cols]),
        )
        metric = finalize_api_metric(metric, db_ingestion_success=True)
        record_api_metrics(postgres, [metric])
    except Exception as exc:
        metric = finalize_api_metric(metric, db_ingestion_success=False, error_reason=str(exc))
        record_api_metrics(postgres, [metric])
        raise
    LOGGER.info("Stored 7-day weather forecast rows=%s", len(forecast_df))


def run_pm25_forecast_and_anomalies():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    features = read_sql_df(postgres, "SELECT * FROM weather_features_final ORDER BY city, date")
    if features.empty:
        LOGGER.warning("weather_features_final is empty; skipping ML forecast & anomaly detection")
        return

    forecasts = forecast_pm25_next_day(features)
    if not forecasts.empty:
        f_cols = list(forecasts.columns)
        upsert_table(
            postgres,
            """
            CREATE TABLE IF NOT EXISTS city_pm25_forecasts (
                forecast_date DATE NOT NULL,
                based_on_date DATE NOT NULL,
                city TEXT NOT NULL,
                latitude DOUBLE PRECISION,
                longitude DOUBLE PRECISION,
                predicted_pm25 DOUBLE PRECISION NOT NULL,
                persistence_baseline_pm25 DOUBLE PRECISION NOT NULL,
                is_forecast BOOLEAN NOT NULL,
                model_name TEXT NOT NULL,
                train_rows INTEGER NOT NULL,
                val_rows INTEGER,
                test_rows INTEGER NOT NULL,
                validation_mae DOUBLE PRECISION,
                model_mae DOUBLE PRECISION NOT NULL,
                model_rmse DOUBLE PRECISION NOT NULL,
                baseline_mae DOUBLE PRECISION NOT NULL,
                baseline_rmse DOUBLE PRECISION NOT NULL,
                baseline_7d_mae DOUBLE PRECISION,
                beats_baseline BOOLEAN NOT NULL,
                PRIMARY KEY (forecast_date, city)
            );
            ALTER TABLE city_pm25_forecasts ADD COLUMN IF NOT EXISTS val_rows INTEGER;
            ALTER TABLE city_pm25_forecasts ADD COLUMN IF NOT EXISTS validation_mae DOUBLE PRECISION;
            ALTER TABLE city_pm25_forecasts ADD COLUMN IF NOT EXISTS baseline_7d_mae DOUBLE PRECISION;
            """,
            f"""
            INSERT INTO city_pm25_forecasts ({', '.join(f_cols)})
            VALUES %s
            ON CONFLICT (forecast_date, city) DO UPDATE SET
                based_on_date = EXCLUDED.based_on_date,
                predicted_pm25 = EXCLUDED.predicted_pm25,
                persistence_baseline_pm25 = EXCLUDED.persistence_baseline_pm25,
                model_name = EXCLUDED.model_name,
                train_rows = EXCLUDED.train_rows,
                val_rows = EXCLUDED.val_rows,
                test_rows = EXCLUDED.test_rows,
                validation_mae = EXCLUDED.validation_mae,
                model_mae = EXCLUDED.model_mae,
                model_rmse = EXCLUDED.model_rmse,
                baseline_mae = EXCLUDED.baseline_mae,
                baseline_rmse = EXCLUDED.baseline_rmse,
                baseline_7d_mae = EXCLUDED.baseline_7d_mae,
                beats_baseline = EXCLUDED.beats_baseline
            """,
            dataframe_records(forecasts[f_cols]),
        )

    anomalies = detect_environmental_anomalies(features)
    a_cols = [
        "date",
        "city",
        "metric_name",
        "observed_value",
        "baseline_mean",
        "baseline_std",
        "z_score",
        "anomaly_direction",
    ]
    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS city_environmental_anomalies (
            date DATE NOT NULL,
            city TEXT NOT NULL,
            metric_name TEXT NOT NULL,
            observed_value DOUBLE PRECISION NOT NULL,
            baseline_mean DOUBLE PRECISION NOT NULL,
            baseline_std DOUBLE PRECISION NOT NULL,
            z_score DOUBLE PRECISION NOT NULL,
            anomaly_direction TEXT NOT NULL,
            PRIMARY KEY (date, city, metric_name)
        );
        TRUNCATE TABLE city_environmental_anomalies;
        """,
        f"INSERT INTO city_environmental_anomalies ({', '.join(a_cols)}) VALUES %s",
        dataframe_records(anomalies[a_cols]) if not anomalies.empty else [],
    )
    LOGGER.info("PM2.5 forecasts=%s anomalies=%s", len(forecasts), len(anomalies))


def export_analytics_csv():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    ensure_readonly_analytics_role(postgres)
    today = ist_today()
    forecast_df = read_sql_df(
        postgres,
        "SELECT * FROM weather_7d_forecast ORDER BY city, forecast_date"
    )
    if not forecast_df.empty:
        save_dataframe(forecast_df, f"analytics/weather_7d_forecast_{today}.csv")

    pm25_count = 0
    try:
        pm25_df = read_sql_df(
            postgres,
            "SELECT * FROM city_pm25_forecasts ORDER BY forecast_date DESC, city"
        )
        if not pm25_df.empty:
            pm25_count = len(pm25_df)
            save_dataframe(pm25_df, f"analytics/pm25_forecasts_{today}.csv")
    except Exception as exc:
        LOGGER.warning("Skipping pm25_forecasts CSV export: %s", exc)

    anom_count = 0
    try:
        anom_df = read_sql_df(
            postgres,
            "SELECT * FROM city_environmental_anomalies ORDER BY date DESC, city, metric_name"
        )
        if not anom_df.empty:
            anom_count = len(anom_df)
            save_dataframe(anom_df, f"analytics/environmental_anomalies_{today}.csv")
    except Exception as exc:
        LOGGER.warning("Skipping environmental_anomalies CSV export: %s", exc)

    record_pipeline_execution_report(
        postgres,
        "weather_forecast_analytics_dag",
        "export_analytics_csv",
        "SUCCESS",
        records_processed=len(forecast_df) + pm25_count + anom_count,
        details=f"forecast_7d={len(forecast_df)} pm25_ml={pm25_count} anomalies={anom_count}",
    )


with DAG(
    dag_id="weather_forecast_analytics_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=FORECAST_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    tags=["weather", "forecast", "analytics", "optional"],
) as dag:
    fetch_forecast_task = PythonOperator(
        task_id="fetch_7d_weather_forecast",
        python_callable=fetch_7d_weather_forecast,
    )
    ml_anomaly_task = PythonOperator(
        task_id="run_pm25_forecast_and_anomalies",
        python_callable=run_pm25_forecast_and_anomalies,
    )
    export_task = PythonOperator(
        task_id="export_analytics_csv",
        python_callable=export_analytics_csv,
    )

    fetch_forecast_task >> ml_anomaly_task >> export_task
