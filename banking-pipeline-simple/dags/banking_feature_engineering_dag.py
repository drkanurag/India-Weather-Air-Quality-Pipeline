from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    compute_symbol_indicators,
    dataframe_records,
    replace_table,
    run_sql_statements,
    save_dataframe,
    utc_today,
)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def compute_indicators():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    prices = postgres.get_pandas_df(
        """
        SELECT date, symbol, open, high, low, close, volume
        FROM banking_raw_prices
        ORDER BY symbol, date
        """
    )
    indicators = compute_symbol_indicators(prices)

    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS banking_indicators (
            date DATE NOT NULL,
            symbol TEXT NOT NULL,
            open DOUBLE PRECISION,
            high DOUBLE PRECISION,
            low DOUBLE PRECISION,
            close DOUBLE PRECISION,
            volume BIGINT,
            price_change_pct DOUBLE PRECISION,
            ma20 DOUBLE PRECISION,
            ma30 DOUBLE PRECISION,
            rsi DOUBLE PRECISION,
            macd DOUBLE PRECISION,
            volatility_20d DOUBLE PRECISION,
            drawdown_pct DOUBLE PRECISION,
            volume_spike_ratio DOUBLE PRECISION,
            PRIMARY KEY (date, symbol)
        );
        TRUNCATE TABLE banking_indicators;
        """,
        """
        INSERT INTO banking_indicators
            (date, symbol, open, high, low, close, volume, price_change_pct,
             ma20, ma30, rsi, macd, volatility_20d, drawdown_pct,
             volume_spike_ratio)
        VALUES %s
        """,
        dataframe_records(indicators),
    )


def join_fundamentals():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            "CREATE SCHEMA IF NOT EXISTS staging",
            "DROP TABLE IF EXISTS public.banking_features_joined",
            "DROP TABLE IF EXISTS staging.banking_features_joined",
            """
            CREATE TABLE staging.banking_features_joined AS
            SELECT i.date, i.symbol, i.close, i.volume, i.price_change_pct,
                   i.ma20, i.ma30, i.rsi, i.macd, i.volatility_20d,
                   i.drawdown_pct, i.volume_spike_ratio,
                   f.pe_ratio, f.market_cap, f.beta, f.eps
            FROM banking_indicators AS i
            LEFT JOIN banking_fundamentals AS f USING (symbol)
            """,
        ],
    )


def add_trend_flags():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            "CREATE SCHEMA IF NOT EXISTS staging",
            "DROP TABLE IF EXISTS public.banking_features_prepared",
            "DROP TABLE IF EXISTS staging.banking_features_prepared",
            """
            CREATE TABLE staging.banking_features_prepared AS
            SELECT date, symbol, close, volume, price_change_pct, ma20, ma30,
                   rsi, macd, volatility_20d, drawdown_pct, volume_spike_ratio,
                   pe_ratio, market_cap, beta, eps,
                   CASE WHEN ma20 > ma30 THEN 1 ELSE 0 END AS trend_signal,
                   CASE WHEN rsi > 45 AND macd > 0 THEN 1 ELSE 0 END
                       AS momentum_flag,
                   CASE WHEN volume_spike_ratio > 1.5 THEN 1 ELSE 0 END
                       AS volume_flag
            FROM staging.banking_features_joined
            """,
        ],
    )


def load_and_export():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            """
            CREATE TABLE IF NOT EXISTS banking_features_final (
                date DATE NOT NULL,
                symbol TEXT NOT NULL,
                close DOUBLE PRECISION,
                volume BIGINT,
                price_change_pct DOUBLE PRECISION,
                ma20 DOUBLE PRECISION,
                ma30 DOUBLE PRECISION,
                rsi DOUBLE PRECISION,
                macd DOUBLE PRECISION,
                volatility_20d DOUBLE PRECISION,
                drawdown_pct DOUBLE PRECISION,
                volume_spike_ratio DOUBLE PRECISION,
                pe_ratio DOUBLE PRECISION,
                market_cap BIGINT,
                beta DOUBLE PRECISION,
                eps DOUBLE PRECISION,
                trend_signal INTEGER,
                momentum_flag INTEGER,
                volume_flag INTEGER,
                PRIMARY KEY (date, symbol)
            )
            """,
            "TRUNCATE TABLE banking_features_final",
            """
            INSERT INTO banking_features_final
            SELECT * FROM staging.banking_features_prepared
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_banking_features_final_symbol_date
            ON banking_features_final (symbol, date DESC)
            """,
        ],
    )

    features = postgres.get_pandas_df(
        "SELECT * FROM banking_features_final ORDER BY symbol, date"
    )
    if features.empty:
        raise ValueError("Feature engineering produced no rows")
    save_dataframe(features, f"features/banking_features_{utc_today()}.csv")


with DAG(
    dag_id="banking_features_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["banking", "features"],
) as dag:
    compute_indicators_task = PythonOperator(
        task_id="compute_indicators",
        python_callable=compute_indicators,
    )
    join_fundamentals_task = PythonOperator(
        task_id="join_fundamentals",
        python_callable=join_fundamentals,
    )
    add_trend_flags_task = PythonOperator(
        task_id="add_trend_flags",
        python_callable=add_trend_flags,
    )
    load_and_export_task = PythonOperator(
        task_id="load_and_export",
        python_callable=load_and_export,
    )

    (
        compute_indicators_task
        >> join_fundamentals_task
        >> add_trend_flags_task
        >> load_and_export_task
    )
