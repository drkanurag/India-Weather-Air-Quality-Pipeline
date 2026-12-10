from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    add_feature_flags,
    aggregate_daily_air_quality,
    aggregate_daily_weather,
    dataframe_records,
    ist_today,
    replace_table,
    run_sql_statements,
    save_dataframe,
)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def compute_daily_weather():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    hourly = postgres.get_pandas_df(
        """
        SELECT observed_at, city, temperature_2m, relative_humidity_2m,
               apparent_temperature, precipitation, wind_speed_10m
        FROM weather_raw_hourly
        ORDER BY city, observed_at
        """
    )
    daily = aggregate_daily_weather(hourly)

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
            PRIMARY KEY (date, city)
        );
        """,
        """
        INSERT INTO staging.weather_daily_staging
            (date, city, temp_mean, temp_max, temp_min,
             apparent_temp_max, humidity_mean, rain_sum_mm, wind_max_kmh)
        VALUES %s
        """,
        dataframe_records(daily),
    )


def compute_daily_air_quality():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    hourly = postgres.get_pandas_df(
        """
        SELECT observed_at, city, pm10, pm2_5, nitrogen_dioxide, ozone, us_aqi
        FROM air_quality_raw_hourly
        ORDER BY city, observed_at
        """
    )
    daily = aggregate_daily_air_quality(hourly)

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
            PRIMARY KEY (date, city)
        );
        """,
        """
        INSERT INTO staging.air_quality_daily_staging
            (date, city, pm25_mean, pm10_mean, no2_mean, ozone_max, aqi_max)
        VALUES %s
        """,
        dataframe_records(daily),
    )


def join_and_add_flags():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    merged = postgres.get_pandas_df(
        """
        SELECT w.date, w.city, w.temp_mean, w.temp_max, w.temp_min,
               w.apparent_temp_max, w.humidity_mean, w.rain_sum_mm, w.wind_max_kmh,
               a.pm25_mean, a.pm10_mean, a.no2_mean, a.ozone_max, a.aqi_max
        FROM staging.weather_daily_staging AS w
        INNER JOIN staging.air_quality_daily_staging AS a USING (date, city)
        ORDER BY w.city, w.date
        """
    )
    prepared = add_feature_flags(merged)

    replace_table(
        postgres,
        """
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.weather_features_prepared;
        CREATE TABLE staging.weather_features_prepared (
            date DATE NOT NULL,
            city TEXT NOT NULL,
            temp_mean DOUBLE PRECISION,
            temp_max DOUBLE PRECISION,
            temp_min DOUBLE PRECISION,
            apparent_temp_max DOUBLE PRECISION,
            humidity_mean DOUBLE PRECISION,
            rain_sum_mm DOUBLE PRECISION,
            wind_max_kmh DOUBLE PRECISION,
            pm25_mean DOUBLE PRECISION,
            pm10_mean DOUBLE PRECISION,
            no2_mean DOUBLE PRECISION,
            ozone_max DOUBLE PRECISION,
            aqi_max DOUBLE PRECISION,
            aqi_category TEXT,
            pm25_7d_avg DOUBLE PRECISION,
            pm25_prev_7d_avg DOUBLE PRECISION,
            pm25_rising_flag INTEGER,
            heat_level INTEGER,
            rain_flag INTEGER,
            humid_flag INTEGER,
            PRIMARY KEY (date, city)
        );
        """,
        """
        INSERT INTO staging.weather_features_prepared (
            date, city, temp_mean, temp_max, temp_min, apparent_temp_max,
            humidity_mean, rain_sum_mm, wind_max_kmh, pm25_mean, pm10_mean,
            no2_mean, ozone_max, aqi_max, aqi_category, pm25_7d_avg,
            pm25_prev_7d_avg, pm25_rising_flag, heat_level, rain_flag, humid_flag
        ) VALUES %s
        """,
        dataframe_records(prepared),
    )


def load_and_export():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            """
            CREATE TABLE IF NOT EXISTS weather_features_final (
                date DATE NOT NULL,
                city TEXT NOT NULL,
                temp_mean DOUBLE PRECISION,
                temp_max DOUBLE PRECISION,
                temp_min DOUBLE PRECISION,
                apparent_temp_max DOUBLE PRECISION,
                humidity_mean DOUBLE PRECISION,
                rain_sum_mm DOUBLE PRECISION,
                wind_max_kmh DOUBLE PRECISION,
                pm25_mean DOUBLE PRECISION,
                pm10_mean DOUBLE PRECISION,
                no2_mean DOUBLE PRECISION,
                ozone_max DOUBLE PRECISION,
                aqi_max DOUBLE PRECISION,
                aqi_category TEXT,
                pm25_7d_avg DOUBLE PRECISION,
                pm25_prev_7d_avg DOUBLE PRECISION,
                pm25_rising_flag INTEGER,
                heat_level INTEGER,
                rain_flag INTEGER,
                humid_flag INTEGER,
                PRIMARY KEY (date, city)
            )
            """,
            "TRUNCATE TABLE weather_features_final",
            """
            INSERT INTO weather_features_final
            SELECT * FROM staging.weather_features_prepared
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_weather_features_final_city_date
            ON weather_features_final (city, date DESC)
            """,
        ],
    )

    features = postgres.get_pandas_df(
        "SELECT * FROM weather_features_final ORDER BY city, date"
    )
    if features.empty:
        raise ValueError("Feature engineering produced no rows")
    save_dataframe(features, f"features/weather_features_{ist_today()}.csv")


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
