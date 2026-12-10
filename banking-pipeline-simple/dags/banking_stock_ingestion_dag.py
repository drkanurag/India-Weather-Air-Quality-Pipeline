from datetime import datetime, timedelta

import pandas as pd
import yfinance as yf
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    BANK_TICKERS,
    dataframe_records,
    normalize_yfinance_frame,
    replace_table,
    save_dataframe,
    utc_today,
)


LOOKBACK_DAYS = 365
DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _normalize_price_frame(dataframe, ticker):
    frame = normalize_yfinance_frame(dataframe, ticker, time_column="date")
    required_columns = ["date", "symbol", "open", "high", "low", "close", "volume"]
    missing_columns = set(required_columns) - set(frame.columns)
    if missing_columns:
        raise ValueError(f"{ticker} price data missing columns: {sorted(missing_columns)}")
    frame = frame[required_columns]
    frame["date"] = pd.to_datetime(frame["date"]).dt.date
    return frame


def fetch_daily_prices():
    today = utc_today()
    start_date = today - timedelta(days=LOOKBACK_DAYS)
    frames = []
    for ticker in BANK_TICKERS:
        prices = yf.download(
            ticker,
            start=start_date,
            end=today,
            interval="1d",
            auto_adjust=False,
            progress=False,
            threads=False,
        )
        if prices.empty:
            raise ValueError(f"No daily price data returned for {ticker}")
        frames.append(_normalize_price_frame(prices, ticker))

    dataframe = pd.concat(frames, ignore_index=True).sort_values(["symbol", "date"])
    dataframe["volume"] = pd.to_numeric(dataframe["volume"], errors="coerce")
    if dataframe["volume"].isna().any():
        raise ValueError("Daily price data contains missing volume values")
    dataframe["volume"] = dataframe["volume"].astype("int64")

    return save_dataframe(dataframe, f"raw/banking_raw_{today}.csv")


def fetch_fundamentals():
    today = utc_today()
    rows = []
    for ticker in BANK_TICKERS:
        info = yf.Ticker(ticker).info or {}
        rows.append(
            {
                "symbol": ticker,
                "pe_ratio": info.get("trailingPE"),
                "market_cap": info.get("marketCap"),
                "beta": info.get("beta"),
                "eps": info.get("trailingEps"),
            }
        )

    dataframe = pd.DataFrame(rows)
    for column in ("pe_ratio", "market_cap", "beta", "eps"):
        dataframe[column] = pd.to_numeric(dataframe[column], errors="coerce")
    dataframe["market_cap"] = dataframe["market_cap"].round().astype("Int64")
    return save_dataframe(dataframe, f"fundamentals/banking_fundamentals_{today}.csv")


def load_to_postgres(**context):
    ti = context["ti"]
    raw_csv = ti.xcom_pull(task_ids="fetch_daily_prices")
    fundamentals_csv = ti.xcom_pull(task_ids="fetch_fundamentals")
    if not raw_csv or not fundamentals_csv:
        raise ValueError("Missing staged CSV paths from upstream extraction tasks")

    raw_df = pd.read_csv(raw_csv)
    raw_df["date"] = pd.to_datetime(raw_df["date"]).dt.date
    raw_df["volume"] = pd.to_numeric(raw_df["volume"], errors="raise").astype("int64")

    fundamentals_df = pd.read_csv(fundamentals_csv)
    for column in ("pe_ratio", "market_cap", "beta", "eps"):
        fundamentals_df[column] = pd.to_numeric(fundamentals_df[column], errors="coerce")
    fundamentals_df["market_cap"] = fundamentals_df["market_cap"].round().astype("Int64")

    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS banking_raw_prices (
            date DATE NOT NULL,
            symbol TEXT NOT NULL,
            open DOUBLE PRECISION,
            high DOUBLE PRECISION,
            low DOUBLE PRECISION,
            close DOUBLE PRECISION,
            volume BIGINT,
            PRIMARY KEY (date, symbol)
        );
        TRUNCATE TABLE banking_raw_prices;
        """,
        """
        INSERT INTO banking_raw_prices
            (date, symbol, open, high, low, close, volume)
        VALUES %s
        """,
        dataframe_records(raw_df),
    )
    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS banking_fundamentals (
            symbol TEXT PRIMARY KEY,
            pe_ratio DOUBLE PRECISION,
            market_cap BIGINT,
            beta DOUBLE PRECISION,
            eps DOUBLE PRECISION
        );
        TRUNCATE TABLE banking_fundamentals;
        """,
        """
        INSERT INTO banking_fundamentals
            (symbol, pe_ratio, market_cap, beta, eps)
        VALUES %s
        """,
        dataframe_records(fundamentals_df),
    )


with DAG(
    dag_id="banking_ingestion_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["banking", "batch", "ingestion"],
) as dag:
    fetch_prices_task = PythonOperator(
        task_id="fetch_daily_prices",
        python_callable=fetch_daily_prices,
    )
    fetch_fundamentals_task = PythonOperator(
        task_id="fetch_fundamentals",
        python_callable=fetch_fundamentals,
    )
    load_to_postgres_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    [fetch_prices_task, fetch_fundamentals_task] >> load_to_postgres_task
