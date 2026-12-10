from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    SCORE_COMPONENT_COLUMNS,
    dataframe_records,
    ist_today,
    replace_table,
    run_sql_statements,
    save_dataframe,
    score_city_snapshot,
    upsert_table,
)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def score_latest_rows():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    latest = postgres.get_pandas_df(
        """
        SELECT DISTINCT ON (city) *
        FROM weather_features_final
        ORDER BY city, date DESC
        """
    )
    scores = score_city_snapshot(latest)

    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS city_risk_scores (
            city TEXT PRIMARY KEY,
            risk_score INTEGER NOT NULL CHECK (risk_score BETWEEN 0 AND 9),
            aqi_points INTEGER NOT NULL,
            pm25_trend_points INTEGER NOT NULL,
            heat_points INTEGER NOT NULL,
            rain_points INTEGER NOT NULL,
            humidity_points INTEGER NOT NULL,
            aqi_max DOUBLE PRECISION,
            pm25_mean DOUBLE PRECISION,
            apparent_temp_max DOUBLE PRECISION,
            rain_sum_mm DOUBLE PRECISION,
            score_date DATE NOT NULL
        );
        TRUNCATE TABLE city_risk_scores;
        """,
        """
        INSERT INTO city_risk_scores
            (city, risk_score, aqi_points, pm25_trend_points, heat_points,
             rain_points, humidity_points, aqi_max, pm25_mean,
             apparent_temp_max, rain_sum_mm, score_date)
        VALUES %s
        """,
        dataframe_records(scores),
    )


def build_latest_snapshot():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            """
            CREATE TABLE IF NOT EXISTS weather_dashboard_latest (
                date DATE NOT NULL,
                city TEXT PRIMARY KEY,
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
                risk_score INTEGER NOT NULL
            )
            """,
            "TRUNCATE TABLE weather_dashboard_latest",
            """
            INSERT INTO weather_dashboard_latest
            SELECT DISTINCT ON (f.city) f.*, s.risk_score
            FROM weather_features_final AS f
            JOIN city_risk_scores AS s USING (city)
            ORDER BY f.city, f.date DESC
            """,
        ],
    )

    snapshot = postgres.get_pandas_df(
        "SELECT * FROM weather_dashboard_latest ORDER BY risk_score DESC, city"
    )
    if snapshot.empty:
        raise ValueError("No rows available for weather_dashboard_latest")


def build_top_risk_cities():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            """
            CREATE TABLE IF NOT EXISTS weather_dashboard_top_risk_cities (
                date DATE NOT NULL,
                city TEXT PRIMARY KEY,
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
                risk_score INTEGER NOT NULL
            )
            """,
            "TRUNCATE TABLE weather_dashboard_top_risk_cities",
            """
            INSERT INTO weather_dashboard_top_risk_cities
            SELECT * FROM weather_dashboard_latest
            ORDER BY risk_score DESC, city
            LIMIT 5
            """,
        ],
    )


def append_score_history():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    run_date = ist_today()
    scores = postgres.get_pandas_df(
        f"""
        SELECT city, risk_score, {', '.join(SCORE_COMPONENT_COLUMNS)}
        FROM city_risk_scores
        ORDER BY city
        """
    )
    if scores.empty:
        raise ValueError("No rows found in city_risk_scores for history append")

    scores.insert(0, "run_date", run_date)
    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS city_score_history (
            run_date DATE NOT NULL,
            city TEXT NOT NULL,
            risk_score INTEGER NOT NULL CHECK (risk_score BETWEEN 0 AND 9),
            aqi_points INTEGER NOT NULL,
            pm25_trend_points INTEGER NOT NULL,
            heat_points INTEGER NOT NULL,
            rain_points INTEGER NOT NULL,
            humidity_points INTEGER NOT NULL,
            PRIMARY KEY (run_date, city)
        );
        CREATE INDEX IF NOT EXISTS idx_city_score_history_city_date
            ON city_score_history (city, run_date DESC);
        """,
        """
        INSERT INTO city_score_history
            (run_date, city, risk_score, aqi_points, pm25_trend_points,
             heat_points, rain_points, humidity_points)
        VALUES %s
        ON CONFLICT (run_date, city) DO UPDATE SET
            risk_score = EXCLUDED.risk_score,
            aqi_points = EXCLUDED.aqi_points,
            pm25_trend_points = EXCLUDED.pm25_trend_points,
            heat_points = EXCLUDED.heat_points,
            rain_points = EXCLUDED.rain_points,
            humidity_points = EXCLUDED.humidity_points
        """,
        dataframe_records(scores),
    )


def load_and_export():
    postgres = PostgresHook(postgres_conn_id="weather_pipeline_postgres")
    today = ist_today()
    scores = postgres.get_pandas_df(
        "SELECT * FROM city_risk_scores ORDER BY risk_score DESC, city"
    )
    latest = postgres.get_pandas_df(
        "SELECT * FROM weather_dashboard_latest ORDER BY risk_score DESC, city"
    )
    top_risk = postgres.get_pandas_df(
        "SELECT * FROM weather_dashboard_top_risk_cities ORDER BY risk_score DESC, city"
    )
    if scores.empty or latest.empty or top_risk.empty:
        raise ValueError("Scoring or dashboard tables are empty; check upstream tasks")

    save_dataframe(scores, f"scores/city_scores_{today}.csv")
    save_dataframe(latest, f"dashboard/weather_dashboard_latest_{today}.csv")
    save_dataframe(top_risk, f"dashboard/weather_dashboard_top_risk_{today}.csv")


with DAG(
    dag_id="weather_scoring_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["weather", "air-quality", "scoring", "dashboard"],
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
    export_task = PythonOperator(
        task_id="load_and_export",
        python_callable=load_and_export,
    )

    score_task >> latest_task >> top_risk_task >> history_task >> export_task
