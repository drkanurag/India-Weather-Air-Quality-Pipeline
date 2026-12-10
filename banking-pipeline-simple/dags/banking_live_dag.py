from datetime import datetime, time, timedelta, timezone

import pandas as pd
import yfinance as yf
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    BANK_TICKERS,
    dataframe_records,
    normalize_yfinance_frame,
    replace_table,
    run_sql_statements,
    save_dataframe,
    upsert_table,
    utc_today,
)

IST = timezone(timedelta(hours=5, minutes=30))
NSE_OPEN = time(9, 15)
NSE_CLOSE = time(15, 30)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def fetch_5min_bars(**context):
    dag_run = context.get("dag_run")
    if dag_run is not None and dag_run.run_type == "scheduled":
        now_ist = datetime.now(IST).time()
        if not (NSE_OPEN <= now_ist <= NSE_CLOSE):
            raise AirflowSkipException(
                f"Outside NSE trading hours (09:15-15:30 IST); current IST time is {now_ist:%H:%M}"
            )

    frames = []
    for ticker in BANK_TICKERS:
        bars = yf.download(
            ticker,
            period="1d",
            interval="5m",
            auto_adjust=False,
            progress=False,
            threads=False,
        )
        if bars.empty:
            continue

        bars = normalize_yfinance_frame(bars, ticker, time_column="timestamp")
        if "timestamp" not in bars.columns or "close" not in bars.columns:
            continue
        bars["timestamp"] = pd.to_datetime(bars["timestamp"], utc=True)
        bars["price"] = pd.to_numeric(bars["close"], errors="coerce")
        bars["volume"] = pd.to_numeric(bars["volume"], errors="coerce").astype("Int64")
        bars = bars.dropna(subset=["timestamp", "price"])
        if not bars.empty:
            frames.append(bars[["timestamp", "symbol", "price", "volume"]])

    if not frames:
        raise AirflowSkipException("Yahoo Finance returned no 5-minute bars (market holiday or closed)")

    dataframe = pd.concat(frames, ignore_index=True)
    if dataframe.empty:
        raise AirflowSkipException("Yahoo Finance returned no usable 5-minute bars")

    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    replace_table(
        postgres,
        """
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS public.banking_live_staging;
        DROP TABLE IF EXISTS staging.banking_live_staging;
        CREATE TABLE staging.banking_live_staging (
            timestamp TIMESTAMPTZ NOT NULL,
            symbol TEXT NOT NULL,
            price DOUBLE PRECISION NOT NULL,
            volume BIGINT,
            PRIMARY KEY (timestamp, symbol)
        );
        """,
        """
        INSERT INTO staging.banking_live_staging (timestamp, symbol, price, volume)
        VALUES %s
        """,
        dataframe_records(dataframe),
    )


def append_to_postgres():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    dataframe = postgres.get_pandas_df(
        "SELECT timestamp, symbol, price, volume FROM staging.banking_live_staging"
    )
    if dataframe.empty:
        raise ValueError("No 5-minute bars staged for the Postgres append")

    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS banking_live_prices (
            timestamp TIMESTAMPTZ NOT NULL,
            symbol TEXT NOT NULL,
            price DOUBLE PRECISION NOT NULL,
            volume BIGINT,
            PRIMARY KEY (timestamp, symbol)
        );
        """,
        """
        INSERT INTO banking_live_prices (timestamp, symbol, price, volume)
        VALUES %s
        ON CONFLICT (timestamp, symbol) DO UPDATE
        SET price = EXCLUDED.price, volume = EXCLUDED.volume
        """,
        dataframe_records(dataframe),
    )
    run_sql_statements(
        postgres,
        ["DELETE FROM banking_live_prices WHERE timestamp < NOW() - INTERVAL '30 days'"],
    )


def export_live_csv():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    dataframe = postgres.get_pandas_df(
        """
        SELECT timestamp, symbol, price, volume
        FROM staging.banking_live_staging
        ORDER BY timestamp, symbol
        """
    )
    if dataframe.empty:
        raise ValueError("No 5-minute bars staged for CSV export")
    save_dataframe(dataframe, f"live/banking_live_{utc_today()}.csv")


with DAG(
    dag_id="banking_live_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval="*/5 3-9 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["banking", "micro-batch", "live"],
) as dag:
    fetch_bars_task = PythonOperator(
        task_id="fetch_5min_bars",
        python_callable=fetch_5min_bars,
    )
    append_task = PythonOperator(
        task_id="append_to_postgres",
        python_callable=append_to_postgres,
    )
    export_task = PythonOperator(
        task_id="export_live_csv",
        python_callable=export_live_csv,
    )

    fetch_bars_task >> append_task >> export_task
