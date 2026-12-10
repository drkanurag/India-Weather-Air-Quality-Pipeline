from dataclasses import dataclass
from datetime import datetime, timezone
import os
import tempfile

import numpy as np
import pandas as pd
from psycopg2.extras import execute_values

from file_store import save_file


BANK_TICKERS = (
    "HDFCBANK.NS",
    "ICICIBANK.NS",
    "SBIN.NS",
    "AXISBANK.NS",
    "KOTAKBANK.NS",
    "INDUSINDBK.NS",
    "BANKBARODA.NS",
    "PNB.NS",
)


@dataclass(frozen=True)
class ScoringConfig:
    """Point weights and thresholds for the 0-9 daily banking stock score."""

    trend_points: int = 2
    momentum_points: int = 2
    volume_points: int = 1
    pe_low_threshold: float = 12.0
    pe_mid_threshold: float = 20.0
    pe_low_points: int = 2
    pe_mid_points: int = 1
    beta_threshold: float = 0.5
    beta_points: int = 1
    drawdown_threshold: float = -5.0
    drawdown_points: int = 1
    min_score: int = 0
    max_score: int = 9


DEFAULT_SCORING_CONFIG = ScoringConfig()

INDICATOR_COLUMNS = (
    "date",
    "symbol",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "price_change_pct",
    "ma20",
    "ma30",
    "rsi",
    "macd",
    "volatility_20d",
    "drawdown_pct",
    "volume_spike_ratio",
)

SCORE_COMPONENT_COLUMNS = (
    "trend_score",
    "momentum_score",
    "volume_score",
    "valuation_score",
    "risk_score",
    "pullback_score",
)


def utc_today():
    """Return the current UTC date without using deprecated datetime.utcnow()."""
    return datetime.now(timezone.utc).date()


def save_dataframe(dataframe, object_name):
    """Write a DataFrame to a temporary CSV and copy it into the data store."""
    file_descriptor, local_path = tempfile.mkstemp(suffix=".csv")
    os.close(file_descriptor)
    try:
        dataframe.to_csv(local_path, index=False)
        return save_file(local_path, object_name)
    finally:
        if os.path.exists(local_path):
            os.remove(local_path)


def normalize_yfinance_frame(dataframe, ticker, time_column="date"):
    """Normalize a yfinance DataFrame (single or MultiIndex columns) with lowercase names."""
    frame = dataframe.reset_index()
    if isinstance(frame.columns, pd.MultiIndex):
        frame.columns = [column[0] for column in frame.columns]
    frame.columns = [str(column).lower() for column in frame.columns]

    if time_column == "date" and "date" not in frame.columns and "datetime" in frame.columns:
        frame = frame.rename(columns={"datetime": "date"})
    elif time_column == "timestamp":
        if "datetime" in frame.columns:
            frame = frame.rename(columns={"datetime": "timestamp"})
        elif "date" in frame.columns:
            frame = frame.rename(columns={"date": "timestamp"})

    frame["symbol"] = ticker
    return frame


def dataframe_records(dataframe):
    """Convert a DataFrame into Python-native tuples safe for psycopg2 insertion."""
    records = []
    for row in dataframe.itertuples(index=False, name=None):
        values = []
        for value in row:
            if pd.isna(value):
                values.append(None)
            elif isinstance(value, pd.Timestamp):
                values.append(value.to_pydatetime())
            elif isinstance(value, np.generic):
                values.append(value.item())
            else:
                values.append(value)
        records.append(tuple(values))
    return records


def run_sql_statements(postgres_hook, statements):
    """Execute one or more SQL DDL/DML statements in a single atomic transaction."""
    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    try:
        for statement in statements:
            cursor.execute(statement)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def replace_table(postgres_hook, drop_and_create_sql, insert_sql, records):
    """Atomically recreate a table and bulk-insert records using execute_values."""
    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(drop_and_create_sql)
        if records:
            execute_values(cursor, insert_sql, records, page_size=1000)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def upsert_table(postgres_hook, ensure_table_sql, upsert_sql, records):
    """Atomically ensure a target table exists and bulk-upsert records."""
    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(ensure_table_sql)
        if records:
            execute_values(cursor, upsert_sql, records, page_size=1000)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def compute_symbol_indicators(prices):
    """Compute technical indicators per symbol from daily OHLCV DataFrame."""
    if prices.empty:
        raise ValueError("No raw prices found; run banking_ingestion_dag first")

    frames = []
    for _, group in prices.groupby("symbol", sort=True):
        group = group.sort_values("date").copy()
        group["date"] = pd.to_datetime(group["date"]).dt.date
        group["price_change_pct"] = group["close"].pct_change(fill_method=None) * 100
        group["ma20"] = group["close"].rolling(20).mean()
        group["ma30"] = group["close"].rolling(30).mean()

        change = group["close"].diff()
        gain = change.clip(lower=0).rolling(14).mean()
        loss = -change.clip(upper=0).rolling(14).mean()
        relative_strength = gain / loss.replace(0, np.nan)
        rsi = 100 - (100 / (1 + relative_strength))
        # Flat 14-day window (gain == 0, loss == 0) is neutral 50; pure gains -> 100.
        group["rsi"] = np.where(
            loss == 0,
            np.where(gain == 0, 50.0, 100.0),
            rsi,
        )

        ema12 = group["close"].ewm(span=12, adjust=False).mean()
        ema26 = group["close"].ewm(span=26, adjust=False).mean()
        group["macd"] = ema12 - ema26
        group["hl_range_pct"] = (group["high"] - group["low"]) / group["close"] * 100
        group["volatility_20d"] = group["hl_range_pct"].rolling(20).mean()
        group["avg_volume_20d"] = group["volume"].rolling(20).mean()
        group["volume_spike_ratio"] = group["volume"] / group["avg_volume_20d"]
        rolling_max = group["close"].rolling(30).max()
        group["drawdown_pct"] = (group["close"] - rolling_max) / rolling_max * 100
        frames.append(group)

    indicators = pd.concat(frames, ignore_index=True)
    required = [
        "price_change_pct",
        "ma20",
        "ma30",
        "rsi",
        "macd",
        "volatility_20d",
        "drawdown_pct",
        "volume_spike_ratio",
    ]
    indicators = indicators.dropna(subset=required)
    if indicators.empty:
        raise ValueError("No rows remain after calculating rolling indicators")
    return indicators[list(INDICATOR_COLUMNS)]


def score_feature_snapshot(latest, config=DEFAULT_SCORING_CONFIG):
    """Score the latest feature row per symbol on a 0-9 point scale."""
    if latest.empty:
        raise ValueError("No feature rows found; run banking_features_dag first")

    scored = latest.copy()
    pe_ratio = pd.to_numeric(scored["pe_ratio"], errors="coerce")
    beta = pd.to_numeric(scored["beta"], errors="coerce")

    scored["trend_score"] = scored["trend_signal"].astype(int) * config.trend_points
    scored["momentum_score"] = scored["momentum_flag"].astype(int) * config.momentum_points
    scored["volume_score"] = scored["volume_flag"].astype(int) * config.volume_points

    scored["valuation_score"] = 0
    scored.loc[pe_ratio.notna() & (pe_ratio < config.pe_low_threshold), "valuation_score"] = config.pe_low_points
    scored.loc[
        pe_ratio.notna() & (pe_ratio >= config.pe_low_threshold) & (pe_ratio <= config.pe_mid_threshold),
        "valuation_score",
    ] = config.pe_mid_points

    scored["risk_score"] = (beta.notna() & (beta < config.beta_threshold)).astype(int) * config.beta_points
    scored["pullback_score"] = (scored["drawdown_pct"] < config.drawdown_threshold).astype(int) * config.drawdown_points
    scored["final_score"] = scored[list(SCORE_COMPONENT_COLUMNS)].sum(axis=1).astype(int)

    if (scored["final_score"] > config.max_score).any() or (scored["final_score"] < config.min_score).any():
        raise ValueError(
            f"Calculated stock score is outside the required {config.min_score}-{config.max_score} range"
        )

    return scored[
        [
            "symbol",
            "final_score",
            *SCORE_COMPONENT_COLUMNS,
            "pe_ratio",
            "beta",
            "close",
        ]
    ].copy()
