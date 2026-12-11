from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    AIR_QUALITY_HOURLY_VARS,
    FEATURE_COLUMNS,
    WEATHER_HOURLY_VARS,
    add_feature_flags,
    aggregate_daily_air_quality,
    aggregate_daily_weather,
    build_feature_alter_statements,
    build_feature_create_sql,
    dataframe_records,
    ist_today,
    read_sql_df,
    record_pipeline_execution_report,
    replace_table,
    run_sql_statements,
    save_dataframe,
)


LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def compute_daily_weather():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    select_cols = ", ".join(["observed_at", "city", *WEATHER_HOURLY_VARS])
    hourly = read_sql_df(
        postgres,
        f"SELECT {select_cols} FROM weather_raw_hourly ORDER BY city, observed_at"
    )
    daily = aggregate_daily_weather(hourly)

    cols = list(daily.columns)
    replace_table(
        postgres,
        """
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.weather_daily_staging;
        CREATE TABLE staging.weather_daily_staging (
            date DATE NOT NULL,
            city TEXT NOT NULL,
            temp_mean DOUBLE PRECISION,
            temp_max DOUBLE PRECISION,
            temp_min DOUBLE PRECISION,
            apparent_temp_max DOUBLE PRECISION,
            humidity_mean DOUBLE PRECISION,
            rain_sum_mm DOUBLE PRECISION,
            wind_max_kmh DOUBLE PRECISION,
            pressure_mean_hpa DOUBLE PRECISION,
            cloud_cover_mean_pct DOUBLE PRECISION,
            wind_gusts_max_kmh DOUBLE PRECISION,
            weather_obs_count INTEGER,
            PRIMARY KEY (date, city)
        );
        """,
        f"INSERT INTO staging.weather_daily_staging ({', '.join(cols)}) VALUES %s",
        dataframe_records(daily[cols]),
    )
    LOGGER.info("Computed daily weather aggregates rows=%s", len(daily))


def compute_daily_air_quality():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    select_cols = ", ".join(["observed_at", "city", *AIR_QUALITY_HOURLY_VARS])
    hourly = read_sql_df(
        postgres,
        f"SELECT {select_cols} FROM air_quality_raw_hourly ORDER BY city, observed_at"
    )
    daily = aggregate_daily_air_quality(hourly)

    cols = list(daily.columns)
    replace_table(
        postgres,
        """
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.air_quality_daily_staging;
        CREATE TABLE staging.air_quality_daily_staging (
            date DATE NOT NULL,
            city TEXT NOT NULL,
            pm25_mean DOUBLE PRECISION,
            pm10_mean DOUBLE PRECISION,
            no2_mean DOUBLE PRECISION,
            ozone_max DOUBLE PRECISION,
            aqi_max DOUBLE PRECISION,
            co_mean DOUBLE PRECISION,
            so2_mean DOUBLE PRECISION,
            dust_max DOUBLE PRECISION,
            uv_index_max DOUBLE PRECISION,
            aq_obs_count INTEGER,
            PRIMARY KEY (date, city)
        );
        """,
        f"INSERT INTO staging.air_quality_daily_staging ({', '.join(cols)}) VALUES %s",
        dataframe_records(daily[cols]),
    )
    LOGGER.info("Computed daily air-quality aggregates rows=%s", len(daily))


def join_and_add_flags():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    merged = read_sql_df(
        postgres,
        """
        SELECT COALESCE(w.date, a.date) AS date,
               COALESCE(w.city, a.city) AS city,
               w.temp_mean, w.temp_max, w.temp_min,
               w.apparent_temp_max, w.humidity_mean, w.rain_sum_mm, w.wind_max_kmh,
               w.pressure_mean_hpa, w.cloud_cover_mean_pct, w.wind_gusts_max_kmh,
               w.weather_obs_count,
               a.pm25_mean, a.pm10_mean, a.no2_mean, a.ozone_max, a.aqi_max,
               a.co_mean, a.so2_mean, a.dust_max, a.uv_index_max,
               a.aq_obs_count
        FROM staging.weather_daily_staging AS w
        FULL OUTER JOIN staging.air_quality_daily_staging AS a USING (date, city)
        ORDER BY city, date
        """
    )
    prepared = add_feature_flags(merged)

    replace_table(
        postgres,
        f"""
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.weather_features_prepared;
        {build_feature_create_sql("staging.weather_features_prepared", primary_key=("date", "city"))}
        """,
        f"""
        INSERT INTO staging.weather_features_prepared ({', '.join(FEATURE_COLUMNS)})
        VALUES %s
        """,
        dataframe_records(prepared),
    )
    LOGGER.info("Prepared daily feature table rows=%s", len(prepared))


def load_and_export():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    feature_cols = ", ".join(FEATURE_COLUMNS)
    update_cols = [col for col in FEATURE_COLUMNS if col not in ("date", "city")]
    update_clause = ", ".join(f"{col} = EXCLUDED.{col}" for col in update_cols)
    run_sql_statements(
        postgres,
        [
            build_feature_create_sql("weather_features_final", primary_key=("date", "city")),
            *build_feature_alter_statements("weather_features_final"),
            f"""
            INSERT INTO weather_features_final ({feature_cols})
            SELECT {feature_cols} FROM staging.weather_features_prepared
            ON CONFLICT (date, city) DO UPDATE SET {update_clause}
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_weather_features_final_city_date
            ON weather_features_final (city, date DESC)
            """,
        ],
    )

    features = read_sql_df(
        postgres,
        "SELECT * FROM weather_features_final ORDER BY city, date"
    )
    if features.empty:
        raise ValueError("Feature engineering produced no rows")
    save_dataframe(features, f"features/weather_features_{ist_today()}.csv")
    record_pipeline_execution_report(
        postgres,
        "weather_features_dag",
        "load_and_export",
        "SUCCESS",
        records_processed=len(features),
        details=f"distinct_dates={features['date'].nunique()} cities={features['city'].nunique()}",
    )


with DAG(
    dag_id="weather_features_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["weather", "air-quality", "features"],
) as dag:
    compute_weather_task = PythonOperator(
        task_id="compute_daily_weather",
        python_callable=compute_daily_weather,
    )
    compute_aq_task = PythonOperator(
        task_id="compute_daily_air_quality",
        python_callable=compute_daily_air_quality,
    )
    join_flags_task = PythonOperator(
        task_id="join_and_add_flags",
        python_callable=join_and_add_flags,
    )
    load_export_task = PythonOperator(
        task_id="load_and_export",
        python_callable=load_and_export,
    )

    compute_weather_task >> compute_aq_task >> join_flags_task >> load_export_task
