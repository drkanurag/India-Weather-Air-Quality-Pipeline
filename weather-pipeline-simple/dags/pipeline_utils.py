from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import os
import tempfile

import numpy as np
import pandas as pd
from psycopg2.extras import execute_values
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from file_store import save_file


IST = timezone(timedelta(hours=5, minutes=30))

WEATHER_ENDPOINT = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_ENDPOINT = "https://air-quality-api.open-meteo.com/v1/air-quality"

WEATHER_HOURLY_VARS = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
)
AIR_QUALITY_HOURLY_VARS = (
    "pm10",
    "pm2_5",
    "nitrogen_dioxide",
    "ozone",
    "us_aqi",
)
WEATHER_CURRENT_VARS = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
)
AIR_QUALITY_CURRENT_VARS = (
    "pm2_5",
    "pm10",
    "us_aqi",
)

CITIES = (
    {"name": "Delhi", "latitude": 28.6139, "longitude": 77.2090},
    {"name": "Mumbai", "latitude": 19.0760, "longitude": 72.8777},
    {"name": "Bengaluru", "latitude": 12.9716, "longitude": 77.5946},
    {"name": "Chennai", "latitude": 13.0827, "longitude": 80.2707},
    {"name": "Kolkata", "latitude": 22.5726, "longitude": 88.3639},
    {"name": "Hyderabad", "latitude": 17.3850, "longitude": 78.4867},
    {"name": "Pune", "latitude": 18.5204, "longitude": 73.8567},
    {"name": "Ahmedabad", "latitude": 23.0225, "longitude": 72.5714},
)


@dataclass(frozen=True)
class ScoringConfig:
    """Point weights and thresholds for the 0-9 daily city weather & AQI risk score."""

    aqi_moderate_min: float = 50.0
    aqi_sensitive_min: float = 100.0
    aqi_unhealthy_min: float = 150.0
    aqi_very_unhealthy_min: float = 200.0
    aqi_moderate_points: int = 1
    aqi_sensitive_points: int = 2
    aqi_unhealthy_points: int = 3
    aqi_very_unhealthy_points: int = 4
    pm25_rising_ratio: float = 1.10
    pm25_trend_points: int = 1
    heat_level_1_threshold: float = 35.0
    heat_level_2_threshold: float = 40.0
    rain_threshold_mm: float = 20.0
    rain_points: int = 1
    humidity_threshold_pct: float = 80.0
    humidity_points: int = 1
    min_score: int = 0
    max_score: int = 9


DEFAULT_SCORING_CONFIG = ScoringConfig()

FEATURE_SCHEMA = (
    ("date", "DATE NOT NULL"),
    ("city", "TEXT NOT NULL"),
    ("temp_mean", "DOUBLE PRECISION"),
    ("temp_max", "DOUBLE PRECISION"),
    ("temp_min", "DOUBLE PRECISION"),
    ("apparent_temp_max", "DOUBLE PRECISION"),
    ("humidity_mean", "DOUBLE PRECISION"),
    ("rain_sum_mm", "DOUBLE PRECISION"),
    ("wind_max_kmh", "DOUBLE PRECISION"),
    ("pm25_mean", "DOUBLE PRECISION"),
    ("pm10_mean", "DOUBLE PRECISION"),
    ("no2_mean", "DOUBLE PRECISION"),
    ("ozone_max", "DOUBLE PRECISION"),
    ("aqi_max", "DOUBLE PRECISION"),
    ("aqi_category", "TEXT"),
    ("pm25_7d_avg", "DOUBLE PRECISION"),
    ("pm25_prev_7d_avg", "DOUBLE PRECISION"),
    ("pm25_rising_flag", "INTEGER"),
    ("heat_level", "INTEGER"),
    ("rain_flag", "INTEGER"),
    ("humid_flag", "INTEGER"),
)

FEATURE_COLUMNS = tuple(name for name, _ in FEATURE_SCHEMA)


def build_feature_create_sql(table_name, primary_key=("date", "city"), extra_columns=()):
    """Generate a CREATE TABLE IF NOT EXISTS statement from FEATURE_SCHEMA."""
    all_columns = list(FEATURE_SCHEMA) + list(extra_columns)
    column_defs = ",\n    ".join(f"{name} {col_type}" for name, col_type in all_columns)
    pk_clause = f"PRIMARY KEY ({', '.join(primary_key)})"
    return f"CREATE TABLE IF NOT EXISTS {table_name} (\n    {column_defs},\n    {pk_clause}\n);"


def build_feature_alter_statements(table_name, extra_columns=()):
    """Generate ALTER TABLE ... ADD COLUMN IF NOT EXISTS statements for schema evolution."""
    all_columns = list(FEATURE_SCHEMA) + list(extra_columns)
    return [
        f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {name} {col_type};"
        for name, col_type in all_columns
    ]

SCORE_COMPONENT_COLUMNS = (
    "aqi_points",
    "pm25_trend_points",
    "heat_points",
    "rain_points",
    "humidity_points",
)


def ist_now():
    """Return the current timezone-aware datetime in Asia/Kolkata (UTC+05:30)."""
    return datetime.now(IST)


def ist_today():
    """Return the current calendar date in Asia/Kolkata."""
    return ist_now().date()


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


def _http_session():
    """Create a requests Session configured with 3 retries and exponential backoff."""
    retry = Retry(
        total=3,
        connect=3,
        read=3,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_open_meteo_json(endpoint, params, timeout=30):
    """Fetch multi-city JSON from Open-Meteo and validate status, error flag, and length."""
    query = dict(params)
    query["latitude"] = ",".join(str(city["latitude"]) for city in CITIES)
    query["longitude"] = ",".join(str(city["longitude"]) for city in CITIES)

    with _http_session() as session:
        response = session.get(endpoint, params=query, timeout=timeout)
    if response.status_code >= 400:
        try:
            error_payload = response.json()
        except ValueError:
            error_payload = None
        if isinstance(error_payload, dict) and error_payload.get("reason"):
            raise ValueError(
                f"Open-Meteo API error ({response.status_code}): {error_payload['reason']}"
            )
        response.raise_for_status()

    payload = response.json()
    if isinstance(payload, dict):
        if payload.get("error"):
            reason = payload.get("reason", "Unknown Open-Meteo API error")
            raise ValueError(f"Open-Meteo API error: {reason}")
        raise ValueError(f"Expected a list of {len(CITIES)} city responses, got dict")

    if not isinstance(payload, list) or len(payload) != len(CITIES):
        actual = len(payload) if isinstance(payload, list) else type(payload).__name__
        raise ValueError(f"Expected {len(CITIES)} city responses from Open-Meteo, got {actual}")

    return payload


def _parse_ist_timestamps(values):
    """Parse ISO timestamps returned by Open-Meteo (timezone=Asia/Kolkata) as TIMESTAMPTZ."""
    parsed = pd.to_datetime(values, errors="raise")
    if parsed.tz is None:
        return parsed.tz_localize(IST)
    return parsed.tz_convert(IST)


def parse_open_meteo_response(payload, value_columns, mode="hourly", now_ist=None):
    """Validate and flatten a multi-city Open-Meteo JSON response into a DataFrame."""
    if not isinstance(payload, list) or len(payload) != len(CITIES):
        actual = len(payload) if isinstance(payload, list) else type(payload).__name__
        raise ValueError(f"Expected {len(CITIES)} city responses, got {actual}")

    cutoff = now_ist if now_ist is not None else ist_now()
    if cutoff.tzinfo is None:
        cutoff = cutoff.replace(tzinfo=IST)

    frames = []
    for city_meta, item in zip(CITIES, payload):
        if not isinstance(item, dict):
            raise ValueError(f"Invalid response item for {city_meta['name']}: expected dict")
        if item.get("error"):
            reason = item.get("reason", "Unknown Open-Meteo API error")
            raise ValueError(f"Open-Meteo error for {city_meta['name']}: {reason}")

        city_name = city_meta["name"]
        if mode == "hourly":
            block = item.get("hourly")
            if not isinstance(block, dict) or "time" not in block:
                raise ValueError(f"Missing hourly block or time array for {city_name}")
            times = block["time"]
            expected_len = len(times)
            data = {"observed_at": _parse_ist_timestamps(times), "city": city_name}
            for col in value_columns:
                if col not in block:
                    raise ValueError(f"Missing hourly column '{col}' for {city_name}")
                series = block[col]
                if len(series) != expected_len:
                    raise ValueError(
                        f"Length mismatch for {city_name}.{col}: {len(series)} != {expected_len}"
                    )
                data[col] = pd.to_numeric(pd.Series(series, dtype="object"), errors="coerce")
            frame = pd.DataFrame(data)
            frame = frame[frame["observed_at"] <= cutoff].copy()
            frames.append(frame)
        elif mode == "current":
            block = item.get("current")
            if not isinstance(block, dict) or "time" not in block:
                raise ValueError(f"Missing current block or time for {city_name}")
            observed_at = _parse_ist_timestamps([block["time"]])[0]
            row = {"observed_at": observed_at, "city": city_name}
            for col in value_columns:
                val = block.get(col)
                row[col] = np.nan if val is None else float(val)
            frames.append(pd.DataFrame([row]))
        else:
            raise ValueError(f"Unsupported Open-Meteo parse mode: {mode}")

    combined = pd.concat(frames, ignore_index=True)
    return combined.sort_values(["city", "observed_at"]).reset_index(drop=True)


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


def replace_table(postgres_hook, create_and_truncate_sql, insert_sql, records):
    """Atomically ensure/truncate a table and bulk-insert records using execute_values."""
    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(create_and_truncate_sql)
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


def classify_aqi_category(aqi_max):
    """Map US AQI maximum value to standard AQI category label."""
    if pd.isna(aqi_max):
        return None
    val = float(aqi_max)
    if val <= 50:
        return "Good"
    if val <= 100:
        return "Moderate"
    if val <= 150:
        return "Unhealthy for Sensitive Groups"
    if val <= 200:
        return "Unhealthy"
    if val <= 300:
        return "Very Unhealthy"
    return "Hazardous"


def _filter_complete_days(hourly_df, today_ist=None):
    """Filter hourly rows to complete Asia/Kolkata calendar days strictly before today_ist."""
    cutoff_date = today_ist if today_ist is not None else ist_today()
    df = hourly_df.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True).dt.tz_convert(IST)
    df["date"] = df["observed_at"].dt.date
    return df[df["date"] < cutoff_date]


def aggregate_daily_weather(weather_hourly_df, today_ist=None):
    """Aggregate complete-day hourly weather rows into one row per (date, city)."""
    if weather_hourly_df.empty:
        raise ValueError("No raw weather rows found; run weather_ingestion_dag first")
    complete = _filter_complete_days(weather_hourly_df, today_ist=today_ist)
    if complete.empty:
        raise ValueError("No complete-day weather rows available")
    return complete.groupby(["date", "city"], as_index=False).agg(
        temp_mean=("temperature_2m", "mean"),
        temp_max=("temperature_2m", "max"),
        temp_min=("temperature_2m", "min"),
        apparent_temp_max=("apparent_temperature", "max"),
        humidity_mean=("relative_humidity_2m", "mean"),
        rain_sum_mm=("precipitation", lambda s: s.sum(min_count=1)),
        wind_max_kmh=("wind_speed_10m", "max"),
    )


def aggregate_daily_air_quality(air_quality_hourly_df, today_ist=None):
    """Aggregate complete-day hourly air-quality rows into one row per (date, city)."""
    if air_quality_hourly_df.empty:
        raise ValueError("No raw air-quality rows found; run weather_ingestion_dag first")
    complete = _filter_complete_days(air_quality_hourly_df, today_ist=today_ist)
    if complete.empty:
        raise ValueError("No complete-day air-quality rows available")
    return complete.groupby(["date", "city"], as_index=False).agg(
        pm25_mean=("pm2_5", "mean"),
        pm10_mean=("pm10", "mean"),
        no2_mean=("nitrogen_dioxide", "mean"),
        ozone_max=("ozone", "max"),
        aqi_max=("us_aqi", "max"),
    )


def add_feature_flags(merged_df, config=DEFAULT_SCORING_CONFIG):
    """Compute AQI category, 7-day PM2.5 averages, and weather/AQI risk flags."""
    if merged_df.empty:
        raise ValueError("No matching daily weather and air-quality rows after join")

    frames = []
    for _, group in merged_df.groupby("city", sort=True):
        group = group.sort_values("date").copy()
        group["aqi_category"] = group["aqi_max"].apply(classify_aqi_category)
        group["pm25_7d_avg"] = group["pm25_mean"].rolling(7, min_periods=7).mean()
        group["pm25_prev_7d_avg"] = group["pm25_7d_avg"].shift(7)
        group["pm25_rising_flag"] = (
            group["pm25_7d_avg"].notna()
            & group["pm25_prev_7d_avg"].notna()
            & (group["pm25_7d_avg"] > config.pm25_rising_ratio * group["pm25_prev_7d_avg"])
        ).astype(int)

        apparent = pd.to_numeric(group["apparent_temp_max"], errors="coerce")
        group["heat_level"] = np.where(
            apparent.notna() & (apparent >= config.heat_level_2_threshold),
            2,
            np.where(apparent.notna() & (apparent >= config.heat_level_1_threshold), 1, 0),
        ).astype(int)

        rain = pd.to_numeric(group["rain_sum_mm"], errors="coerce")
        group["rain_flag"] = (rain.notna() & (rain >= config.rain_threshold_mm)).astype(int)

        humidity = pd.to_numeric(group["humidity_mean"], errors="coerce")
        group["humid_flag"] = (humidity.notna() & (humidity >= config.humidity_threshold_pct)).astype(int)

        frames.append(group)

    result = pd.concat(frames, ignore_index=True).sort_values(["city", "date"]).reset_index(drop=True)
    return result[list(FEATURE_COLUMNS)]


def build_daily_features(weather_hourly_df, air_quality_hourly_df, today_ist=None, config=DEFAULT_SCORING_CONFIG):
    """Aggregate complete-day hourly weather & air-quality rows into daily city features."""
    daily_weather = aggregate_daily_weather(weather_hourly_df, today_ist=today_ist)
    daily_aq = aggregate_daily_air_quality(air_quality_hourly_df, today_ist=today_ist)
    merged = pd.merge(daily_weather, daily_aq, on=["date", "city"], how="inner")
    return add_feature_flags(merged, config=config)


def _aqi_to_points(aqi_val, config):
    if pd.isna(aqi_val):
        return 0
    val = float(aqi_val)
    if val <= config.aqi_moderate_min:
        return 0
    if val <= config.aqi_sensitive_min:
        return config.aqi_moderate_points
    if val <= config.aqi_unhealthy_min:
        return config.aqi_sensitive_points
    if val <= config.aqi_very_unhealthy_min:
        return config.aqi_unhealthy_points
    return config.aqi_very_unhealthy_points


def score_city_snapshot(latest_df, config=DEFAULT_SCORING_CONFIG):
    """Score the latest feature row per city on a 0-9 point risk scale."""
    if latest_df.empty:
        raise ValueError("No feature rows found; run weather_features_dag first")

    scored = latest_df.copy()
    scored["aqi_points"] = scored["aqi_max"].apply(lambda v: _aqi_to_points(v, config)).astype(int)
    scored["pm25_trend_points"] = (
        pd.to_numeric(scored["pm25_rising_flag"], errors="coerce").fillna(0).astype(int) * config.pm25_trend_points
    )
    scored["heat_points"] = (
        pd.to_numeric(scored["heat_level"], errors="coerce").fillna(0).astype(int)
    )
    scored["rain_points"] = (
        pd.to_numeric(scored["rain_flag"], errors="coerce").fillna(0).astype(int) * config.rain_points
    )
    scored["humidity_points"] = (
        pd.to_numeric(scored["humid_flag"], errors="coerce").fillna(0).astype(int) * config.humidity_points
    )
    scored["risk_score"] = scored[list(SCORE_COMPONENT_COLUMNS)].sum(axis=1).astype(int)

    if (scored["risk_score"] > config.max_score).any() or (scored["risk_score"] < config.min_score).any():
        raise ValueError(
            f"Calculated city risk_score is outside the required {config.min_score}-{config.max_score} range"
        )

    if "date" in scored.columns and "score_date" not in scored.columns:
        scored["score_date"] = scored["date"]

    return scored[
        [
            "city",
            "risk_score",
            *SCORE_COMPONENT_COLUMNS,
            "aqi_max",
            "pm25_mean",
            "apparent_temp_max",
            "rain_sum_mm",
            "score_date",
        ]
    ].copy()
