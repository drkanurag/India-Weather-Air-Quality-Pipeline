from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import random
import tempfile
import time

import numpy as np
import pandas as pd
from psycopg2.extras import execute_values
import requests
from requests.adapters import HTTPAdapter
try:
    from sqlalchemy import text as _sa_text
    from sqlalchemy.engine import Connection as _SaConnection
    from sqlalchemy.engine import Engine as _SaEngine
except ImportError:  # pragma: no cover - optional in bare unit test envs
    _sa_text = None
    _SaConnection = ()
    _SaEngine = ()
from urllib3.util.retry import Retry

from file_store import save_file


LOGGER = logging.getLogger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))


class BoundedOpenMeteoRetry(Retry):
    """Apply short exponential delays and cap untrusted Retry-After values."""

    max_backoff_seconds = 8.0
    max_retry_after_seconds = 10.0

    def get_backoff_time(self):
        backoff = min(super().get_backoff_time(), self.max_backoff_seconds)
        if backoff:
            return min(self.max_backoff_seconds, backoff + random.uniform(0.0, 0.5))
        return 0.0

    def sleep_for_retry(self, response):
        retry_after = self.get_retry_after(response)
        if retry_after is None:
            return False
        time.sleep(min(max(retry_after, 0.0), self.max_retry_after_seconds))
        return True

WEATHER_ENDPOINT = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_ENDPOINT = "https://air-quality-api.open-meteo.com/v1/air-quality"

# Verified against live Open-Meteo APIs: /v1/forecast supports past_days 0..93 (rejects >=94 with HTTP 400);
# 92 days (~3 months) is Open-Meteo's documented multi-endpoint safe single-call bound.
DEFAULT_HISTORICAL_LOOKBACK_DAYS = 90
OPEN_METEO_FORECAST_MAX_PAST_DAYS = 92
OPEN_METEO_MIN_LOOKBACK_DAYS = 14

WEATHER_HOURLY_VARS = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
    "surface_pressure",
    "cloud_cover",
    "wind_gusts_10m",
)
AIR_QUALITY_HOURLY_VARS = (
    "pm10",
    "pm2_5",
    "nitrogen_dioxide",
    "ozone",
    "us_aqi",
    "carbon_monoxide",
    "sulphur_dioxide",
    "dust",
    "uv_index",
)
WEATHER_CURRENT_VARS = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "wind_speed_10m",
    "surface_pressure",
    "cloud_cover",
    "wind_gusts_10m",
)
AIR_QUALITY_CURRENT_VARS = (
    "pm2_5",
    "pm10",
    "us_aqi",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "dust",
    "uv_index",
)

DEFAULT_CITIES = (
    {"name": "Delhi", "latitude": 28.6139, "longitude": 77.2090},
    {"name": "Mumbai", "latitude": 19.0760, "longitude": 72.8777},
    {"name": "Bengaluru", "latitude": 12.9716, "longitude": 77.5946},
    {"name": "Chennai", "latitude": 13.0827, "longitude": 80.2707},
    {"name": "Kolkata", "latitude": 22.5726, "longitude": 88.3639},
    {"name": "Hyderabad", "latitude": 17.3850, "longitude": 78.4867},
    {"name": "Pune", "latitude": 18.5204, "longitude": 73.8567},
    {"name": "Ahmedabad", "latitude": 23.0225, "longitude": 72.5714},
)

VALID_RANGES = {
    "temperature_2m": (-20.0, 60.0),
    "apparent_temperature": (-25.0, 70.0),
    "relative_humidity_2m": (0.0, 100.0),
    "precipitation": (0.0, 500.0),
    "wind_speed_10m": (0.0, 250.0),
    "surface_pressure": (850.0, 1080.0),
    "cloud_cover": (0.0, 100.0),
    "wind_gusts_10m": (0.0, 350.0),
    "pm2_5": (0.0, 2000.0),
    "pm10": (0.0, 3000.0),
    "nitrogen_dioxide": (0.0, 1000.0),
    "ozone": (0.0, 1000.0),
    "us_aqi": (0.0, 1000.0),
    "carbon_monoxide": (0.0, 50000.0),
    "sulphur_dioxide": (0.0, 5000.0),
    "dust": (0.0, 5000.0),
    "uv_index": (0.0, 20.0),
}


def load_cities(config_path=None):
    """Load city coordinates from PIPELINE_CITIES_JSON, config file, or DEFAULT_CITIES."""
    raw_json = os.environ.get("PIPELINE_CITIES_JSON", "").strip()
    if raw_json:
        records = json.loads(raw_json)
    else:
        candidate = config_path or os.environ.get("PIPELINE_CITIES_FILE")
        if not candidate:
            default_file = Path(__file__).resolve().parents[1] / "config" / "cities.json"
            if default_file.exists():
                candidate = str(default_file)
        if candidate and Path(candidate).exists():
            records = json.loads(Path(candidate).read_text(encoding="utf-8"))
        else:
            return DEFAULT_CITIES

    if not isinstance(records, list) or not records:
        raise ValueError("City configuration must be a non-empty JSON list")

    validated = []
    for entry in records:
        if not isinstance(entry, dict) or not {"name", "latitude", "longitude"}.issubset(entry):
            raise ValueError(f"Invalid city config entry: {entry}")
        lat = float(entry["latitude"])
        lon = float(entry["longitude"])
        if not (-90.0 <= lat <= 90.0) or not (-180.0 <= lon <= 180.0):
            raise ValueError(f"Invalid coordinates for city {entry['name']}: ({lat}, {lon})")
        validated.append({"name": str(entry["name"]), "latitude": lat, "longitude": lon})
    return tuple(validated)


CITIES = load_cities()


def get_historical_lookback_days(default=DEFAULT_HISTORICAL_LOOKBACK_DAYS):
    """Return validated configurable historical lookback days (PIPELINE_HISTORICAL_DAYS, default 90)."""
    raw = os.environ.get("PIPELINE_HISTORICAL_DAYS", "").strip()
    days = int(raw) if raw else int(default)
    if days < OPEN_METEO_MIN_LOOKBACK_DAYS or days > OPEN_METEO_FORECAST_MAX_PAST_DAYS:
        raise ValueError(
            f"PIPELINE_HISTORICAL_DAYS must be between {OPEN_METEO_MIN_LOOKBACK_DAYS} and "
            f"{OPEN_METEO_FORECAST_MAX_PAST_DAYS} (Open-Meteo forecast past_days limit); got {days}."
        )
    return days


@dataclass(frozen=True)
class ScoringConfig:
    """Point weights and thresholds for the 0-9 daily city environmental risk score."""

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


@dataclass(frozen=True)
class DQConfig:
    """Thresholds for hourly completeness, scoring eligibility, and live timestamp sync."""

    expected_days: int = DEFAULT_HISTORICAL_LOOKBACK_DAYS
    expected_hours_per_day: int = 24
    min_completeness_for_score: float = 75.0
    high_confidence_completeness: float = 95.0
    critical_min_completeness_pct: float = 50.0
    min_cities_critical: int = 1
    live_sync_tolerance_minutes: float = 60.0
    live_stale_minutes: float = 90.0
    pm25_rolling_min_periods: int = 5


DEFAULT_SCORING_CONFIG = ScoringConfig()
DEFAULT_DQ_CONFIG = DQConfig()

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
    ("weather_obs_count", "INTEGER"),
    ("aq_obs_count", "INTEGER"),
    ("data_completeness_pct", "DOUBLE PRECISION"),
    ("temp_dod_change", "DOUBLE PRECISION"),
    ("temp_wow_change", "DOUBLE PRECISION"),
    ("pm25_dod_change", "DOUBLE PRECISION"),
    ("pm25_wow_change", "DOUBLE PRECISION"),
    ("pressure_mean_hpa", "DOUBLE PRECISION"),
    ("cloud_cover_mean_pct", "DOUBLE PRECISION"),
    ("wind_gusts_max_kmh", "DOUBLE PRECISION"),
    ("co_mean", "DOUBLE PRECISION"),
    ("so2_mean", "DOUBLE PRECISION"),
    ("dust_max", "DOUBLE PRECISION"),
    ("uv_index_max", "DOUBLE PRECISION"),
)

FEATURE_COLUMNS = tuple(name for name, _ in FEATURE_SCHEMA)

SCORE_COMPONENT_COLUMNS = (
    "aqi_points",
    "pm25_trend_points",
    "heat_points",
    "rain_points",
    "humidity_points",
)


def build_table_create_sql(table_name, schema, primary_key):
    """Generate a CREATE TABLE IF NOT EXISTS statement from a (column, type) schema tuple."""
    column_defs = ",\n    ".join(f"{name} {col_type}" for name, col_type in schema)
    pk_clause = f"PRIMARY KEY ({', '.join(primary_key)})"
    return f"CREATE TABLE IF NOT EXISTS {table_name} (\n    {column_defs},\n    {pk_clause}\n);"


def build_table_alter_statements(table_name, schema):
    """Generate ALTER TABLE ... ADD COLUMN IF NOT EXISTS statements for safe schema evolution."""
    return [
        f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {name} {col_type};"
        for name, col_type in schema
    ]


def build_feature_create_sql(table_name, primary_key=("date", "city"), extra_columns=()):
    """Generate a CREATE TABLE IF NOT EXISTS statement from FEATURE_SCHEMA."""
    return build_table_create_sql(table_name, list(FEATURE_SCHEMA) + list(extra_columns), primary_key)


def build_feature_alter_statements(table_name, extra_columns=()):
    """Generate ALTER TABLE ... ADD COLUMN IF NOT EXISTS statements for schema evolution."""
    return build_table_alter_statements(table_name, list(FEATURE_SCHEMA) + list(extra_columns))


def ist_now():
    """Return the current timezone-aware datetime in Asia/Kolkata (UTC+05:30)."""
    return datetime.now(IST)


def ist_today():
    """Return the current calendar date in Asia/Kolkata."""
    return ist_now().date()


def build_csv_validation_specs():
    """Return strict validation schemas and PostgreSQL mappings for all 13 CSV outputs."""
    dashboard_cols = (
        *FEATURE_COLUMNS,
        "latitude",
        "longitude",
        "risk_score",
        "risk_category",
        "score_status",
        "score_confidence",
        "contributing_factors",
    )
    return {
        "raw/weather_raw_": {
            "table": "weather_raw_hourly",
            "required_cols": ("observed_at", "city", *WEATHER_HOURLY_VARS),
            "non_null_cols": ("observed_at", "city"),
            "timestamp_cols": ("observed_at",),
            "date_cols": (),
            "numeric_cols": WEATHER_HOURLY_VARS,
            "bool_cols": (),
            "unique_keys": ("observed_at", "city"),
            "match_mode": "subset_key",
        },
        "raw/airquality_raw_": {
            "table": "air_quality_raw_hourly",
            "required_cols": ("observed_at", "city", *AIR_QUALITY_HOURLY_VARS),
            "non_null_cols": ("observed_at", "city"),
            "timestamp_cols": ("observed_at",),
            "date_cols": (),
            "numeric_cols": AIR_QUALITY_HOURLY_VARS,
            "bool_cols": (),
            "unique_keys": ("observed_at", "city"),
            "match_mode": "subset_key",
        },
        "quality/data_quality_report_": {
            "table": "data_quality_reports",
            "required_cols": (
                "report_date",
                "dataset_name",
                "city",
                "total_rows",
                "complete_day_rows",
                "expected_complete_day_rows",
                "completeness_pct",
                "missing_values_count",
                "missing_dates_count",
                "missing_observations_count",
                "duplicate_records_count",
                "ingestion_duplicates_detected",
                "out_of_range_count",
                "invalid_timestamp_count",
                "future_timestamp_count",
                "quality_status",
            ),
            "non_null_cols": ("report_date", "dataset_name", "city", "completeness_pct", "quality_status"),
            "timestamp_cols": (),
            "date_cols": ("report_date",),
            "numeric_cols": ("total_rows", "completeness_pct", "duplicate_records_count", "out_of_range_count"),
            "bool_cols": (),
            "unique_keys": ("report_date", "dataset_name", "city"),
            "match_mode": "latest_date_eq",
            "db_date_col": "report_date",
        },
        "features/weather_features_": {
            "table": "weather_features_final",
            "required_cols": FEATURE_COLUMNS,
            "non_null_cols": ("date", "city", "data_completeness_pct"),
            "timestamp_cols": (),
            "date_cols": ("date",),
            "numeric_cols": ("temp_mean", "humidity_mean", "pm25_mean", "aqi_max", "data_completeness_pct"),
            "bool_cols": (),
            "unique_keys": ("date", "city"),
            "match_mode": "exact_count_and_keys",
        },
        "scores/city_scores_": {
            "table": "city_risk_scores",
            "required_cols": (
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
                "score_date",
                "run_date",
            ),
            "non_null_cols": ("city", "risk_category", "score_status", "score_confidence", "score_date", "run_date"),
            "timestamp_cols": (),
            "date_cols": ("score_date", "run_date"),
            "numeric_cols": ("risk_score", "data_completeness_pct", *SCORE_COMPONENT_COLUMNS),
            "bool_cols": (),
            "unique_keys": ("city",),
            "match_mode": "exact_count_and_keys",
        },
        "scores/city_score_history_": {
            "table": "city_score_history",
            "required_cols": (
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
            ),
            "non_null_cols": ("observation_date", "run_date", "city", "risk_category", "score_status"),
            "timestamp_cols": (),
            "date_cols": ("observation_date", "run_date"),
            "numeric_cols": ("risk_score", "data_completeness_pct", *SCORE_COMPONENT_COLUMNS),
            "bool_cols": (),
            "unique_keys": ("observation_date", "city"),
            "match_mode": "exact_count_and_keys",
        },
        "dashboard/weather_dashboard_latest_": {
            "table": "weather_dashboard_latest",
            "required_cols": dashboard_cols,
            "non_null_cols": ("date", "city", "risk_category", "score_status"),
            "timestamp_cols": (),
            "date_cols": ("date",),
            "numeric_cols": ("temp_mean", "pm25_mean", "aqi_max", "risk_score", "data_completeness_pct"),
            "bool_cols": (),
            "unique_keys": ("city",),
            "match_mode": "exact_count_and_keys",
        },
        "dashboard/weather_dashboard_top_risk_": {
            "table": "weather_dashboard_top_risk_cities",
            "required_cols": dashboard_cols,
            "non_null_cols": ("date", "city", "risk_score", "risk_category"),
            "timestamp_cols": (),
            "date_cols": ("date",),
            "numeric_cols": ("risk_score", "aqi_max"),
            "bool_cols": (),
            "unique_keys": ("city",),
            "match_mode": "exact_count_and_keys",
        },
        "kpis/pipeline_kpis_": {
            "table": "pipeline_kpi_metrics",
            "required_cols": ("run_date", "kpi_name", "actual_value", "target_value", "unit", "source_table", "formula", "kpi_status"),
            "non_null_cols": ("run_date", "kpi_name", "target_value", "unit", "kpi_status"),
            "timestamp_cols": (),
            "date_cols": ("run_date",),
            "numeric_cols": ("actual_value", "target_value"),
            "bool_cols": (),
            "unique_keys": ("run_date", "kpi_name"),
            "match_mode": "latest_date_eq",
            "db_date_col": "run_date",
        },
        "live/weather_live_": {
            "table": "weather_live_readings",
            "required_cols": (
                "observed_at",
                "weather_observed_at",
                "air_quality_observed_at",
                "timestamp_diff_minutes",
                "is_stale_or_mismatched",
                "sync_status",
                "invalid_values_count",
                "city",
                *WEATHER_CURRENT_VARS,
                *AIR_QUALITY_CURRENT_VARS,
            ),
            "non_null_cols": ("observed_at", "weather_observed_at", "is_stale_or_mismatched", "sync_status", "city"),
            "timestamp_cols": ("observed_at", "weather_observed_at"),
            "date_cols": (),
            "numeric_cols": ("timestamp_diff_minutes", "invalid_values_count", *WEATHER_CURRENT_VARS, *AIR_QUALITY_CURRENT_VARS),
            "bool_cols": ("is_stale_or_mismatched",),
            "unique_keys": ("observed_at", "city"),
            "match_mode": "live_latest_ist_day",
        },
        "analytics/weather_7d_forecast_": {
            "table": "weather_7d_forecast",
            "required_cols": (
                "forecast_date",
                "city",
                "latitude",
                "longitude",
                "temperature_2m_max",
                "temperature_2m_min",
                "apparent_temperature_max",
                "precipitation_sum",
                "wind_speed_10m_max",
                "is_forecast",
                "fetched_at",
            ),
            "non_null_cols": ("forecast_date", "city", "latitude", "longitude", "is_forecast", "fetched_at"),
            "timestamp_cols": ("fetched_at",),
            "date_cols": ("forecast_date",),
            "numeric_cols": ("latitude", "longitude", "temperature_2m_max", "temperature_2m_min"),
            "bool_cols": ("is_forecast",),
            "unique_keys": ("forecast_date", "city"),
            "match_mode": "exact_count_and_keys",
        },
        "analytics/pm25_forecasts_": {
            "table": "city_pm25_forecasts",
            "required_cols": (
                "forecast_date",
                "based_on_date",
                "city",
                "predicted_pm25",
                "persistence_baseline_pm25",
                "is_forecast",
                "model_name",
                "train_rows",
                "val_rows",
                "test_rows",
                "validation_mae",
                "model_mae",
                "model_rmse",
                "baseline_mae",
                "baseline_rmse",
                "baseline_7d_mae",
                "beats_baseline",
            ),
            "non_null_cols": ("forecast_date", "based_on_date", "city", "predicted_pm25", "is_forecast", "model_name"),
            "timestamp_cols": (),
            "date_cols": ("forecast_date", "based_on_date"),
            "numeric_cols": ("predicted_pm25", "persistence_baseline_pm25", "model_mae", "model_rmse", "baseline_mae"),
            "bool_cols": ("is_forecast", "beats_baseline"),
            "unique_keys": ("forecast_date", "city"),
            "match_mode": "exact_count_and_keys",
        },
        "analytics/environmental_anomalies_": {
            "table": "city_environmental_anomalies",
            "required_cols": (
                "date",
                "city",
                "metric_name",
                "observed_value",
                "baseline_mean",
                "baseline_std",
                "z_score",
                "anomaly_direction",
            ),
            "non_null_cols": ("date", "city", "metric_name", "observed_value", "z_score", "anomaly_direction"),
            "timestamp_cols": (),
            "date_cols": ("date",),
            "numeric_cols": ("observed_value", "baseline_mean", "baseline_std", "z_score"),
            "bool_cols": (),
            "unique_keys": ("date", "city", "metric_name"),
            "match_mode": "exact_count_and_keys",
        },
    }


def resolve_csv_spec(object_name):
    """Return matching CSV validation specification for a given output object path."""
    normalized = str(object_name).replace("\\", "/")
    specs = build_csv_validation_specs()
    for prefix, spec in specs.items():
        if normalized.startswith(prefix):
            return spec
    return None


def validate_csv_dataframe(dataframe, object_name):
    """Validate CSV structure, non-null keys, timestamps, finite numeric types, booleans, and uniqueness."""
    if dataframe is None or dataframe.empty:
        raise ValueError(f"Refusing to export or accept empty CSV for {object_name}")

    spec = resolve_csv_spec(object_name)
    if spec is None:
        return {"rows": len(dataframe), "columns": len(dataframe.columns), "spec_matched": False}

    missing_cols = [col for col in spec["required_cols"] if col not in dataframe.columns]
    if missing_cols:
        raise ValueError(f"CSV {object_name} is missing required columns: {missing_cols}")

    for col in spec["non_null_cols"]:
        null_cnt = int(dataframe[col].isna().sum())
        if null_cnt > 0:
            raise ValueError(f"CSV {object_name} has {null_cnt} null values in mandatory column '{col}'")

    for col in spec["timestamp_cols"]:
        parsed = pd.to_datetime(dataframe[col], utc=True, errors="coerce")
        invalid_cnt = int((dataframe[col].notna() & parsed.isna()).sum())
        if invalid_cnt > 0:
            raise ValueError(f"CSV {object_name} has {invalid_cnt} unparseable timestamps in '{col}'")

    for col in spec["date_cols"]:
        parsed = pd.to_datetime(dataframe[col], errors="coerce")
        invalid_cnt = int((dataframe[col].notna() & parsed.isna()).sum())
        if invalid_cnt > 0:
            raise ValueError(f"CSV {object_name} has {invalid_cnt} unparseable dates in '{col}'")

    for col in spec["numeric_cols"]:
        if col not in dataframe.columns:
            continue
        raw_series = dataframe[col]
        num = pd.to_numeric(raw_series, errors="coerce")
        bad_cast = int((raw_series.notna() & num.isna()).sum())
        inf_cnt = int(np.isinf(num.dropna()).sum()) if not num.dropna().empty else 0
        if bad_cast > 0 or inf_cnt > 0:
            raise ValueError(f"CSV {object_name} column '{col}' has non-numeric={bad_cast} or infinite={inf_cnt} values")

    for col in spec["bool_cols"]:
        vals = dataframe[col].dropna().astype(str).str.lower()
        bad_bool = int((~vals.isin(["true", "false", "1", "0"])).sum())
        if bad_bool > 0:
            raise ValueError(f"CSV {object_name} column '{col}' has {bad_bool} invalid boolean values")

    key_cols = list(spec["unique_keys"])
    dup_cnt = int(dataframe.duplicated(subset=key_cols).sum())
    if dup_cnt > 0:
        raise ValueError(f"CSV {object_name} has {dup_cnt} duplicate primary-key rows on {key_cols}")

    return {"rows": len(dataframe), "columns": len(dataframe.columns), "spec_matched": True, "table": spec["table"]}


def read_sql_df(connectable, sql, params=None):
    """Execute SQL using a SQLAlchemy Engine/Connection whenever available to avoid pandas DBAPI2 warnings."""
    if hasattr(connectable, "get_sqlalchemy_engine") and _sa_text is not None:
        engine = connectable.get_sqlalchemy_engine()
        if isinstance(engine, _SaEngine):
            with engine.connect() as conn:
                if params is not None:
                    res = conn.exec_driver_sql(sql, params)
                    return pd.DataFrame(res.fetchall(), columns=list(res.keys()))
                return pd.read_sql_query(_sa_text(sql), conn)
    if hasattr(connectable, "get_pandas_df"):
        return (
            connectable.get_pandas_df(sql, parameters=params)
            if params is not None
            else connectable.get_pandas_df(sql)
        )
    if _sa_text is not None and isinstance(connectable, _SaEngine):
        with connectable.connect() as conn:
            if params is not None:
                res = conn.exec_driver_sql(sql, params)
                return pd.DataFrame(res.fetchall(), columns=list(res.keys()))
            return pd.read_sql_query(_sa_text(sql), conn)
    if _sa_text is not None and isinstance(connectable, _SaConnection):
        if params is not None:
            res = connectable.exec_driver_sql(sql, params)
            return pd.DataFrame(res.fetchall(), columns=list(res.keys()))
        return pd.read_sql_query(_sa_text(sql), connectable)
    return pd.read_sql_query(sql, connectable, params=params)


def verify_csv_file_against_postgres(csv_path, object_name, connection):
    """Validate an exported CSV on disk and verify row/key/value consistency against PostgreSQL."""
    df = pd.read_csv(csv_path)
    info = validate_csv_dataframe(df, object_name)
    spec = resolve_csv_spec(object_name)
    if spec is None:
        return info

    table = spec["table"]
    mode = spec["match_mode"]
    key_cols = list(spec["unique_keys"])

    if mode == "exact_count_and_keys":
        db_df = read_sql_df(connection, f"SELECT {', '.join(key_cols)} FROM {table}")
        if len(df) != len(db_df):
            raise ValueError(f"Row count mismatch for {object_name}: csv={len(df)} db={len(db_df)}")
        csv_keys = {tuple(str(v)[:10] if c in spec["date_cols"] else str(v) for c, v in zip(key_cols, row)) for row in df[key_cols].itertuples(index=False, name=None)}
        db_keys = {tuple(str(v)[:10] if c in spec["date_cols"] else str(v) for c, v in zip(key_cols, row)) for row in db_df[key_cols].itertuples(index=False, name=None)}
        if csv_keys != db_keys:
            raise ValueError(f"Key set mismatch between CSV {object_name} and PostgreSQL table {table}")
    elif mode == "latest_date_eq":
        dcol = spec["db_date_col"]
        db_df = read_sql_df(
            connection,
            f"SELECT {', '.join(key_cols)} FROM {table} WHERE {dcol} = (SELECT MAX({dcol}) FROM {table})",
        )
        if len(df) != len(db_df):
            raise ValueError(f"Latest-slice row count mismatch for {object_name}: csv={len(df)} db={len(db_df)}")
    elif mode == "live_latest_ist_day":
        db_df = read_sql_df(
            connection,
            f"""
            SELECT observed_at, city
            FROM {table}
            WHERE (observed_at AT TIME ZONE 'Asia/Kolkata')::date = (
                SELECT MAX((observed_at AT TIME ZONE 'Asia/Kolkata')::date) FROM {table}
            )
            """,
        )
        if len(df) != len(db_df):
            raise ValueError(f"Live IST-day row count mismatch for {object_name}: csv={len(df)} db={len(db_df)}")
    elif mode == "subset_key":
        db_cnt = int(read_sql_df(connection, f"SELECT COUNT(*) AS n FROM {table}")["n"].iloc[0])
        if len(df) > db_cnt:
            raise ValueError(f"Raw CSV {object_name} exceeds DB rows: csv={len(df)} db={db_cnt}")
        min_ts = pd.to_datetime(df["observed_at"], utc=True).min().isoformat()
        max_ts = pd.to_datetime(df["observed_at"], utc=True).max().isoformat()
        db_window_cnt = int(
            read_sql_df(
                connection,
                f"SELECT COUNT(*) AS n FROM {table} WHERE observed_at BETWEEN %s::timestamptz AND %s::timestamptz",
                params=(min_ts, max_ts),
            )["n"].iloc[0]
        )
        if db_window_cnt < len(df):
            raise ValueError(f"Raw DB window {min_ts}..{max_ts} missing CSV rows for {object_name}: csv={len(df)} db_window={db_window_cnt}")

    return {**info, "db_verified": True}


def save_dataframe(dataframe, object_name):
    """Validate schema/types/timestamps, write to a temporary CSV, and copy into data store."""
    validate_csv_dataframe(dataframe, object_name)
    file_descriptor, local_path = tempfile.mkstemp(suffix=".csv")
    os.close(file_descriptor)
    try:
        dataframe.to_csv(local_path, index=False)
        target = save_file(local_path, object_name)
        LOGGER.info("Exported %s rows -> %s", len(dataframe), target)
        return target
    finally:
        if os.path.exists(local_path):
            os.remove(local_path)


def send_pipeline_alert(subject, html_content):
    """Send an optional email notification when PIPELINE_ALERTS_ENABLED=true and recipients exist."""
    enabled = os.environ.get("PIPELINE_ALERTS_ENABLED", "false").strip().lower() in {"1", "true", "yes"}
    recipients_raw = os.environ.get("PIPELINE_ALERT_EMAILS", "").strip()
    smtp_host = os.environ.get("AIRFLOW__SMTP__SMTP_HOST", "").strip()
    if not enabled or not recipients_raw or not smtp_host:
        LOGGER.info("Alert skipped (disabled or unconfigured): %s", subject)
        return False

    recipients = [addr.strip() for addr in recipients_raw.split(",") if addr.strip()]
    if not recipients:
        return False

    try:
        from airflow.utils.email import send_email

        send_email(to=recipients, subject=subject, html_content=html_content)
        LOGGER.info("Sent pipeline alert '%s' to %s", subject, recipients)
        return True
    except Exception as exc:
        LOGGER.warning("Failed to send optional alert '%s': %s", subject, exc)
        return False


def _http_session():
    """Create a requests Session with bounded retries for transient GET failures."""
    retry = BoundedOpenMeteoRetry(
        total=2,
        connect=2,
        read=2,
        status=2,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_open_meteo_with_metrics(
    endpoint,
    params,
    timeout=(5, 25),
    dataset_name="weather",
    mode="hourly",
    dag_id="manual",
    task_id="manual",
    cities=None,
):
    """Fetch multi-city JSON from Open-Meteo, returning (payload, api_metric_dict)."""
    city_list = tuple(cities) if cities is not None else load_cities()
    query = dict(params)
    query["latitude"] = ",".join(str(city["latitude"]) for city in city_list)
    query["longitude"] = ",".join(str(city["longitude"]) for city in city_list)

    started = time.monotonic()
    recorded_at = ist_now()
    http_status = None
    error_reason = None
    payload = None

    try:
        with _http_session() as session:
            response = session.get(endpoint, params=query, timeout=timeout)
        http_status = int(response.status_code)

        if response.status_code >= 400:
            try:
                error_payload = response.json()
            except ValueError:
                error_payload = None
            if isinstance(error_payload, dict) and error_payload.get("reason"):
                error_reason = f"Open-Meteo API error ({response.status_code}): {error_payload['reason']}"
                raise ValueError(error_reason)
            response.raise_for_status()

        payload = response.json()
        if isinstance(payload, dict):
            if payload.get("error"):
                reason = payload.get("reason", "Unknown Open-Meteo API error")
                error_reason = f"Open-Meteo API error: {reason}"
                raise ValueError(error_reason)
            error_reason = f"Expected a list of {len(city_list)} city responses, got dict"
            raise ValueError(error_reason)

        if not isinstance(payload, list) or len(payload) != len(city_list):
            actual = len(payload) if isinstance(payload, list) else type(payload).__name__
            error_reason = f"Expected {len(city_list)} city responses from Open-Meteo, got {actual}"
            raise ValueError(error_reason)

        duration_ms = round((time.monotonic() - started) * 1000.0, 2)
        metric = {
            "recorded_at": recorded_at,
            "dag_id": dag_id,
            "task_id": task_id,
            "dataset_name": dataset_name,
            "mode": mode,
            "endpoint": endpoint,
            "http_status": http_status,
            "http_success": True,
            "parse_success": None,
            "validation_success": None,
            "db_ingestion_success": None,
            "processing_status": "PENDING",
            "success": False,
            "duration_ms": duration_ms,
            "records_fetched": len(payload),
            "error_reason": None,
        }
        LOGGER.info(
            "API fetch success dataset=%s mode=%s status=%s duration_ms=%s cities=%s",
            dataset_name,
            mode,
            http_status,
            duration_ms,
            len(payload),
        )
        return payload, metric
    except Exception as exc:
        duration_ms = round((time.monotonic() - started) * 1000.0, 2)
        metric = {
            "recorded_at": recorded_at,
            "dag_id": dag_id,
            "task_id": task_id,
            "dataset_name": dataset_name,
            "mode": mode,
            "endpoint": endpoint,
            "http_status": http_status,
            "http_success": False,
            "parse_success": False,
            "validation_success": False,
            "db_ingestion_success": False,
            "processing_status": "FAILED",
            "success": False,
            "duration_ms": duration_ms,
            "records_fetched": 0,
            "error_reason": error_reason or str(exc),
        }
        LOGGER.error(
            "API fetch failed dataset=%s mode=%s status=%s duration_ms=%s reason=%s",
            dataset_name,
            mode,
            http_status,
            duration_ms,
            metric["error_reason"],
        )
        exc.api_metric = metric
        raise


def finalize_api_metric(
    metric,
    parse_success=None,
    validation_success=None,
    db_ingestion_success=None,
    error_reason=None,
):
    """Update stage-level ingestion telemetry flags and compute overall end-to-end success."""
    updated = dict(metric)
    if parse_success is not None:
        updated["parse_success"] = bool(parse_success)
    if validation_success is not None:
        updated["validation_success"] = bool(validation_success)
    if db_ingestion_success is not None:
        updated["db_ingestion_success"] = bool(db_ingestion_success)
    if error_reason:
        updated["error_reason"] = str(error_reason)

    stage_flags = [
        updated.get("http_success"),
        updated.get("parse_success"),
        updated.get("validation_success"),
        updated.get("db_ingestion_success"),
    ]
    if any(flag is False for flag in stage_flags):
        updated["processing_status"] = "FAILED"
        updated["success"] = False
    elif all(flag is True for flag in stage_flags):
        updated["processing_status"] = "SUCCESS"
        updated["success"] = True
    else:
        updated["processing_status"] = "PENDING"
        updated["success"] = False
    return updated


def fetch_open_meteo_json(endpoint, params, timeout=30, cities=None):
    """Fetch multi-city JSON from Open-Meteo and validate status, error flag, and length."""
    payload, _ = fetch_open_meteo_with_metrics(
        endpoint,
        params,
        timeout=timeout,
        cities=cities,
    )
    return payload


def _to_nullable_bool(val):
    if pd.isna(val):
        return None
    return bool(val)


def record_api_metrics(postgres_hook, metrics):
    """Persist one or more API & pipeline-stage telemetry records into pipeline_api_metrics."""
    if not metrics:
        return
    frame = pd.DataFrame(metrics)
    frame["recorded_at"] = pd.to_datetime(frame["recorded_at"], utc=True)
    frame["http_status"] = pd.to_numeric(frame["http_status"], errors="coerce").astype("Int64")
    for stage_col in ("http_success", "parse_success", "validation_success", "db_ingestion_success"):
        if stage_col not in frame.columns:
            frame[stage_col] = frame["success"] if stage_col == "http_success" else None
        frame[stage_col] = frame[stage_col].map(_to_nullable_bool).astype("object")
    frame["success"] = frame["success"].astype(bool)
    if "processing_status" not in frame.columns:
        frame["processing_status"] = np.where(frame["success"], "SUCCESS", "FAILED")
    frame["processing_status"] = frame["processing_status"].fillna("PENDING").astype(str)
    frame["duration_ms"] = pd.to_numeric(
        frame["duration_ms"] if "duration_ms" in frame.columns else pd.Series([np.nan] * len(frame)),
        errors="coerce",
    )
    frame["records_fetched"] = (
        pd.to_numeric(
            frame["records_fetched"] if "records_fetched" in frame.columns else pd.Series([0] * len(frame)),
            errors="coerce",
        )
        .fillna(0)
        .astype(int)
    )
    if "error_reason" not in frame.columns:
        frame["error_reason"] = None
    if "duplicates_detected" not in frame.columns:
        frame["duplicates_detected"] = 0
    frame["duplicates_detected"] = pd.to_numeric(frame["duplicates_detected"], errors="coerce").fillna(0).astype(int)

    cols = [
        "recorded_at",
        "dag_id",
        "task_id",
        "dataset_name",
        "mode",
        "endpoint",
        "http_status",
        "http_success",
        "parse_success",
        "validation_success",
        "db_ingestion_success",
        "processing_status",
        "success",
        "duration_ms",
        "records_fetched",
        "duplicates_detected",
        "error_reason",
    ]
    upsert_table(
        postgres_hook,
        """
        CREATE TABLE IF NOT EXISTS pipeline_api_metrics (
            recorded_at TIMESTAMPTZ NOT NULL,
            dag_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            dataset_name TEXT NOT NULL,
            mode TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            http_status INTEGER,
            http_success BOOLEAN,
            parse_success BOOLEAN,
            validation_success BOOLEAN,
            db_ingestion_success BOOLEAN,
            processing_status TEXT NOT NULL DEFAULT 'PENDING',
            success BOOLEAN NOT NULL,
            duration_ms DOUBLE PRECISION,
            records_fetched INTEGER NOT NULL,
            duplicates_detected INTEGER NOT NULL DEFAULT 0,
            error_reason TEXT,
            PRIMARY KEY (recorded_at, dag_id, task_id, dataset_name)
        );
        ALTER TABLE pipeline_api_metrics ADD COLUMN IF NOT EXISTS duplicates_detected INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE pipeline_api_metrics ADD COLUMN IF NOT EXISTS http_success BOOLEAN;
        ALTER TABLE pipeline_api_metrics ADD COLUMN IF NOT EXISTS parse_success BOOLEAN;
        ALTER TABLE pipeline_api_metrics ADD COLUMN IF NOT EXISTS validation_success BOOLEAN;
        ALTER TABLE pipeline_api_metrics ADD COLUMN IF NOT EXISTS db_ingestion_success BOOLEAN;
        ALTER TABLE pipeline_api_metrics ADD COLUMN IF NOT EXISTS processing_status TEXT NOT NULL DEFAULT 'PENDING';
        UPDATE pipeline_api_metrics
        SET processing_status = CASE
                WHEN COALESCE(http_success, FALSE)
                 AND COALESCE(parse_success, FALSE)
                 AND COALESCE(validation_success, FALSE)
                 AND COALESCE(db_ingestion_success, FALSE)
                THEN 'SUCCESS'
                WHEN http_success IS FALSE
                  OR parse_success IS FALSE
                  OR validation_success IS FALSE
                  OR db_ingestion_success IS FALSE
                THEN 'FAILED'
                ELSE 'PENDING'
            END
        WHERE processing_status = 'PENDING'
          AND (db_ingestion_success IS NOT NULL OR success IS FALSE);
        CREATE INDEX IF NOT EXISTS idx_pipeline_api_metrics_time
            ON pipeline_api_metrics (recorded_at DESC, dataset_name);
        """,
        f"""
        INSERT INTO pipeline_api_metrics ({', '.join(cols)})
        VALUES %s
        ON CONFLICT (recorded_at, dag_id, task_id, dataset_name) DO UPDATE SET
            http_status = EXCLUDED.http_status,
            http_success = EXCLUDED.http_success,
            parse_success = COALESCE(EXCLUDED.parse_success, pipeline_api_metrics.parse_success),
            validation_success = COALESCE(EXCLUDED.validation_success, pipeline_api_metrics.validation_success),
            db_ingestion_success = COALESCE(EXCLUDED.db_ingestion_success, pipeline_api_metrics.db_ingestion_success),
            processing_status = EXCLUDED.processing_status,
            success = EXCLUDED.success,
            duration_ms = EXCLUDED.duration_ms,
            records_fetched = EXCLUDED.records_fetched,
            duplicates_detected = EXCLUDED.duplicates_detected,
            error_reason = EXCLUDED.error_reason
        """,
        dataframe_records(frame[cols]),
    )


def record_pipeline_execution_report(
    postgres_hook,
    dag_id,
    task_id,
    execution_status,
    records_processed=0,
    failure_reason=None,
    details=None,
):
    """Record persistent pipeline execution status and failure diagnostics into PostgreSQL."""
    executed_at = ist_now()
    row = pd.DataFrame(
        [
            {
                "executed_at": executed_at,
                "dag_id": str(dag_id),
                "task_id": str(task_id),
                "execution_status": str(execution_status),
                "records_processed": int(records_processed or 0),
                "failure_reason": str(failure_reason) if failure_reason else None,
                "details": str(details) if details else None,
            }
        ]
    )
    cols = [
        "executed_at",
        "dag_id",
        "task_id",
        "execution_status",
        "records_processed",
        "failure_reason",
        "details",
    ]
    upsert_table(
        postgres_hook,
        """
        CREATE TABLE IF NOT EXISTS pipeline_execution_reports (
            executed_at TIMESTAMPTZ NOT NULL,
            dag_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            execution_status TEXT NOT NULL,
            records_processed INTEGER NOT NULL DEFAULT 0,
            failure_reason TEXT,
            details TEXT,
            PRIMARY KEY (executed_at, dag_id, task_id)
        );
        CREATE INDEX IF NOT EXISTS idx_pipeline_execution_reports_time
            ON pipeline_execution_reports (executed_at DESC, dag_id);
        """,
        f"""
        INSERT INTO pipeline_execution_reports ({', '.join(cols)})
        VALUES %s
        ON CONFLICT (executed_at, dag_id, task_id) DO UPDATE SET
            execution_status = EXCLUDED.execution_status,
            records_processed = EXCLUDED.records_processed,
            failure_reason = EXCLUDED.failure_reason,
            details = EXCLUDED.details
        """,
        dataframe_records(row[cols]),
    )


def _parse_ist_timestamps(values):
    """Parse ISO timestamps returned by Open-Meteo (timezone=Asia/Kolkata) as TIMESTAMPTZ."""
    parsed = pd.to_datetime(values, errors="raise")
    if parsed.tz is None:
        return parsed.tz_localize(IST)
    return parsed.tz_convert(IST)


def parse_open_meteo_response(payload, value_columns, mode="hourly", now_ist=None, cities=None):
    """Validate and flatten a multi-city Open-Meteo JSON response into a DataFrame."""
    city_list = tuple(cities) if cities is not None else load_cities()
    if not isinstance(payload, list) or len(payload) != len(city_list):
        actual = len(payload) if isinstance(payload, list) else type(payload).__name__
        raise ValueError(f"Expected {len(city_list)} city responses, got {actual}")

    cutoff = now_ist if now_ist is not None else ist_now()
    if cutoff.tzinfo is None:
        cutoff = cutoff.replace(tzinfo=IST)

    frames = []
    for city_meta, item in zip(city_list, payload):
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


def deduplicate_hourly_frame(dataframe):
    """Remove duplicate (observed_at, city) records, returning (clean_df, duplicate_count)."""
    if dataframe.empty:
        return dataframe.copy(), 0
    dup_mask = dataframe.duplicated(subset=["observed_at", "city"], keep="last")
    dup_count = int(dup_mask.sum())
    if dup_count:
        LOGGER.warning("Detected and removed %s duplicate hourly records", dup_count)
    clean_df = dataframe[~dup_mask].sort_values(["city", "observed_at"]).reset_index(drop=True)
    return clean_df, dup_count


def synchronize_live_readings(
    weather_df,
    aq_df,
    tolerance_minutes=DEFAULT_DQ_CONFIG.live_sync_tolerance_minutes,
    stale_minutes=DEFAULT_DQ_CONFIG.live_stale_minutes,
    now_ist=None,
):
    """Match live weather and air-quality readings per city while preserving both timestamps."""
    if weather_df.empty:
        raise ValueError("Live weather readings are empty")

    ref_now = now_ist if now_ist is not None else ist_now()
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=IST)

    w_df = weather_df.rename(columns={"observed_at": "weather_observed_at"}).copy()
    w_df["weather_observed_at"] = pd.to_datetime(w_df["weather_observed_at"], utc=True).dt.tz_convert(IST)

    if aq_df is None or aq_df.empty:
        merged = w_df.copy()
        merged["air_quality_observed_at"] = pd.NaT
        for col in AIR_QUALITY_CURRENT_VARS:
            merged[col] = np.nan
    else:
        a_df = aq_df.rename(columns={"observed_at": "air_quality_observed_at"}).copy()
        a_df["air_quality_observed_at"] = pd.to_datetime(
            a_df["air_quality_observed_at"], utc=True
        ).dt.tz_convert(IST)
        merged = pd.merge(w_df, a_df, on="city", how="left")

    merged["observed_at"] = merged["weather_observed_at"]
    diff_min = (
        (merged["weather_observed_at"] - merged["air_quality_observed_at"])
        .abs()
        .dt.total_seconds()
        / 60.0
    )
    merged["timestamp_diff_minutes"] = diff_min.round(2)

    age_weather = (pd.Timestamp(ref_now) - merged["weather_observed_at"]).dt.total_seconds() / 60.0
    age_aq = (pd.Timestamp(ref_now) - merged["air_quality_observed_at"]).dt.total_seconds() / 60.0

    is_missing_aq = merged["air_quality_observed_at"].isna()
    is_mismatched = (~is_missing_aq) & (merged["timestamp_diff_minutes"] > tolerance_minutes)
    is_stale = (age_weather > stale_minutes) | ((~is_missing_aq) & (age_aq > stale_minutes))

    merged["is_stale_or_mismatched"] = (is_missing_aq | is_mismatched | is_stale).astype(bool)
    merged["sync_status"] = np.where(
        is_missing_aq,
        "MISSING_AQ",
        np.where(
            is_mismatched & is_stale,
            "STALE_AND_MISMATCHED",
            np.where(
                is_mismatched,
                "MISMATCHED",
                np.where(
                    is_stale,
                    "STALE",
                    np.where(merged["timestamp_diff_minutes"] > 0, "AQ_TOLERANCE_LAG", "SYNCED"),
                ),
            ),
        ),
    )

    ordered_cols = [
        "observed_at",
        "weather_observed_at",
        "air_quality_observed_at",
        "timestamp_diff_minutes",
        "is_stale_or_mismatched",
        "sync_status",
        "city",
        *WEATHER_CURRENT_VARS,
        *AIR_QUALITY_CURRENT_VARS,
    ]
    return merged[ordered_cols].sort_values(["city", "observed_at"]).reset_index(drop=True)


def validate_and_clean_live_frame(dataframe, value_columns):
    """Validate live numeric values against VALID_RANGES, mask out-of-range to NaN, and count anomalies."""
    cleaned = dataframe.copy()
    cleaned, dup_count = deduplicate_hourly_frame(cleaned)
    invalid_counts = pd.Series(0, index=cleaned.index, dtype="int64")

    for col in value_columns:
        if col not in cleaned.columns:
            continue
        series = pd.to_numeric(cleaned[col], errors="coerce")
        if col in VALID_RANGES:
            low, high = VALID_RANGES[col]
            bad = series.notna() & ((series < low) | (series > high))
            if bad.any():
                LOGGER.warning("Masked %s out-of-range live values in %s", int(bad.sum()), col)
                invalid_counts += bad.astype("int64")
                series = series.where(~bad, np.nan)
        cleaned[col] = series

    cleaned["invalid_values_count"] = invalid_counts.astype(int)
    return cleaned, dup_count


def validate_hourly_dataset(
    dataframe,
    dataset_name,
    value_columns,
    cities=None,
    now_ist=None,
    today_ist=None,
    config=DEFAULT_DQ_CONFIG,
    expected_days=None,
    ingestion_duplicates_detected=0,
):
    """Run 60-day calendar completeness, null, duplicate, range, timestamp, and coverage checks."""
    city_list = tuple(cities) if cities is not None else load_cities()
    expected_city_names = [c["name"] for c in city_list]

    ref_now = now_ist if now_ist is not None else ist_now()
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=IST)
    ref_today = today_ist if today_ist is not None else ref_now.date()
    report_date = ref_today

    n_days = int(
        expected_days
        if expected_days is not None
        else (get_historical_lookback_days() if config == DEFAULT_DQ_CONFIG else config.expected_days)
    )
    expected_calendar_dates = {
        ref_today - timedelta(days=offset) for offset in range(1, n_days + 1)
    }
    expected_per_city = n_days * config.expected_hours_per_day

    if dataframe is None or dataframe.empty:
        rows = [
            {
                "report_date": report_date,
                "dataset_name": dataset_name,
                "city": city_name,
                "total_rows": 0,
                "complete_day_rows": 0,
                "expected_complete_day_rows": expected_per_city,
                "missing_dates_count": n_days,
                "missing_observations_count": expected_per_city,
                "completeness_pct": 0.0,
                "missing_values_count": 0,
                "duplicate_records_count": 0,
                "ingestion_duplicates_detected": int(ingestion_duplicates_detected) if idx == 0 else 0,
                "out_of_range_count": 0,
                "invalid_timestamp_count": 0,
                "future_timestamp_count": 0,
                "quality_status": "CRITICAL_FAIL",
                "notes": "Dataset is empty",
            }
            for idx, city_name in enumerate(expected_city_names)
        ]
        report_df = pd.DataFrame(rows)
        summary = {
            "dataset_name": dataset_name,
            "total_rows": 0,
            "cities_covered": 0,
            "expected_cities": len(expected_city_names),
            "completeness_pct": 0.0,
            "missing_dates_count": int(report_df["missing_dates_count"].sum()),
            "missing_observations_count": int(report_df["missing_observations_count"].sum()),
            "missing_values_count": 0,
            "duplicate_records_count": 0,
            "ingestion_duplicates_detected": int(ingestion_duplicates_detected),
            "out_of_range_count": 0,
            "invalid_timestamp_count": 0,
            "future_timestamp_count": 0,
            "quality_status": "CRITICAL_FAIL",
        }
        return report_df, summary

    df = dataframe.copy()
    parsed_ts = pd.to_datetime(df["observed_at"], utc=True, errors="coerce")
    invalid_ts_mask = parsed_ts.isna()
    parsed_ist = parsed_ts.dt.tz_convert(IST)
    future_ts_mask = (~invalid_ts_mask) & (parsed_ist > pd.Timestamp(ref_now))
    df["_obs_ist"] = parsed_ist
    df["_date"] = parsed_ist.dt.date
    df["_invalid_ts"] = invalid_ts_mask
    df["_future_ts"] = future_ts_mask

    rows = []
    for idx, city_name in enumerate(expected_city_names):
        city_df = df[df["city"] == city_name]
        total_rows = int(len(city_df))
        city_ing_dups = int(ingestion_duplicates_detected) if idx == 0 else 0
        if total_rows == 0:
            rows.append(
                {
                    "report_date": report_date,
                    "dataset_name": dataset_name,
                    "city": city_name,
                    "total_rows": 0,
                    "complete_day_rows": 0,
                    "expected_complete_day_rows": expected_per_city,
                    "missing_dates_count": n_days,
                    "missing_observations_count": expected_per_city,
                    "completeness_pct": 0.0,
                    "missing_values_count": 0,
                    "duplicate_records_count": 0,
                    "ingestion_duplicates_detected": city_ing_dups,
                    "out_of_range_count": 0,
                    "invalid_timestamp_count": 0,
                    "future_timestamp_count": 0,
                    "quality_status": "CRITICAL_FAIL",
                    "notes": "No rows present for city",
                }
            )
            continue

        window_mask = (~city_df["_invalid_ts"]) & (city_df["_date"].isin(expected_calendar_dates))
        window_city = city_df[window_mask]
        complete_rows = int(window_city["_obs_ist"].nunique())
        present_dates = set(window_city["_date"].dropna())
        missing_dates_count = len(expected_calendar_dates - present_dates)
        missing_obs_count = max(0, expected_per_city - complete_rows)
        completeness_pct = (
            round(min(100.0, complete_rows / expected_per_city * 100.0), 2)
            if expected_per_city > 0
            else 0.0
        )

        dup_count = int(city_df.duplicated(subset=["observed_at", "city"]).sum())
        invalid_ts_count = int(city_df["_invalid_ts"].sum())
        future_ts_count = int(city_df["_future_ts"].sum())

        missing_count = 0
        out_of_range_count = 0
        out_of_range_cols = []
        for col in value_columns:
            if col not in city_df.columns:
                missing_count += total_rows
                continue
            series = pd.to_numeric(city_df[col], errors="coerce")
            missing_count += int(series.isna().sum())
            if col in VALID_RANGES:
                low, high = VALID_RANGES[col]
                bad = series.notna() & ((series < low) | (series > high))
                bad_n = int(bad.sum())
                if bad_n > 0:
                    out_of_range_count += bad_n
                    out_of_range_cols.append(f"{col}:{bad_n}")

        notes = []
        if completeness_pct < config.critical_min_completeness_pct:
            notes.append(f"low_completeness={completeness_pct}%")
        elif completeness_pct < config.high_confidence_completeness:
            notes.append(f"partial_completeness={completeness_pct}%")
        if missing_dates_count > 0:
            notes.append(f"missing_dates={missing_dates_count}")
        if missing_obs_count > 0:
            notes.append(f"missing_hours={missing_obs_count}")
        if dup_count > 0:
            notes.append(f"db_duplicates={dup_count}")
        if city_ing_dups > 0:
            notes.append(f"ingestion_duplicates_removed={city_ing_dups}")
        if out_of_range_cols:
            notes.append(f"out_of_range=({','.join(out_of_range_cols)})")
        if invalid_ts_count > 0:
            notes.append(f"invalid_ts={invalid_ts_count}")
        if future_ts_count > 0:
            notes.append(f"future_ts={future_ts_count}")

        if (
            completeness_pct < config.critical_min_completeness_pct
            or invalid_ts_count > 0
            or future_ts_count > 0
        ):
            status = "CRITICAL_FAIL"
        elif (
            completeness_pct < config.high_confidence_completeness
            or missing_dates_count > 0
            or missing_count > 0
            or out_of_range_count > 0
            or dup_count > 0
            or city_ing_dups > 0
        ):
            status = "WARN"
        else:
            status = "PASS"

        rows.append(
            {
                "report_date": report_date,
                "dataset_name": dataset_name,
                "city": city_name,
                "total_rows": total_rows,
                "complete_day_rows": complete_rows,
                "expected_complete_day_rows": expected_per_city,
                "missing_dates_count": missing_dates_count,
                "missing_observations_count": missing_obs_count,
                "completeness_pct": completeness_pct,
                "missing_values_count": missing_count,
                "duplicate_records_count": dup_count,
                "ingestion_duplicates_detected": city_ing_dups,
                "out_of_range_count": out_of_range_count,
                "invalid_timestamp_count": invalid_ts_count,
                "future_timestamp_count": future_ts_count,
                "quality_status": status,
                "notes": "; ".join(notes) if notes else "OK",
            }
        )

    report_df = pd.DataFrame(rows)
    cities_covered = int((report_df["total_rows"] > 0).sum())
    overall_comp = round(float(report_df["completeness_pct"].mean()), 2) if not report_df.empty else 0.0
    statuses = set(report_df["quality_status"])
    if "CRITICAL_FAIL" in statuses or cities_covered < config.min_cities_critical:
        overall_status = "CRITICAL_FAIL"
    elif "WARN" in statuses or cities_covered < len(expected_city_names):
        overall_status = "WARN"
    else:
        overall_status = "PASS"

    summary = {
        "dataset_name": dataset_name,
        "total_rows": int(report_df["total_rows"].sum()),
        "cities_covered": cities_covered,
        "expected_cities": len(expected_city_names),
        "completeness_pct": overall_comp,
        "missing_dates_count": int(report_df["missing_dates_count"].sum()),
        "missing_observations_count": int(report_df["missing_observations_count"].sum()),
        "missing_values_count": int(report_df["missing_values_count"].sum()),
        "duplicate_records_count": int(report_df["duplicate_records_count"].sum()),
        "ingestion_duplicates_detected": int(report_df["ingestion_duplicates_detected"].sum()),
        "out_of_range_count": int(report_df["out_of_range_count"].sum()),
        "invalid_timestamp_count": int(report_df["invalid_timestamp_count"].sum()),
        "future_timestamp_count": int(report_df["future_timestamp_count"].sum()),
        "quality_status": overall_status,
    }
    return report_df, summary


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


def classify_risk_category(risk_score, score_status="OK"):
    """Map 0-9 environmental risk score to descriptive risk category."""
    if score_status != "OK" or pd.isna(risk_score):
        return "Insufficient Data"
    score = int(risk_score)
    if score <= 2:
        return "Low"
    if score <= 4:
        return "Moderate"
    if score <= 6:
        return "High"
    return "Severe"


def _filter_complete_days(hourly_df, today_ist=None):
    """Filter hourly rows to complete Asia/Kolkata calendar days strictly before today_ist."""
    cutoff_date = today_ist if today_ist is not None else ist_today()
    df = hourly_df.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True).dt.tz_convert(IST)
    df["date"] = df["observed_at"].dt.date
    return df[df["date"] < cutoff_date]


def _mask_out_of_range(df, columns):
    """Mask out-of-range numeric values to NaN during transformation while leaving raw data intact."""
    cleaned = df.copy()
    for col in columns:
        if col not in cleaned.columns:
            cleaned[col] = np.nan
            continue
        series = pd.to_numeric(cleaned[col], errors="coerce")
        if col in VALID_RANGES:
            low, high = VALID_RANGES[col]
            series = series.where(series.isna() | ((series >= low) & (series <= high)), np.nan)
        cleaned[col] = series
    return cleaned


def aggregate_daily_weather(weather_hourly_df, today_ist=None):
    """Aggregate complete-day hourly weather rows into one row per (date, city)."""
    if weather_hourly_df.empty:
        raise ValueError("No raw weather rows found; run weather_ingestion_dag first")
    complete = _filter_complete_days(weather_hourly_df, today_ist=today_ist)
    if complete.empty:
        raise ValueError("No complete-day weather rows available")
    complete = _mask_out_of_range(complete, WEATHER_HOURLY_VARS)
    return complete.groupby(["date", "city"], as_index=False).agg(
        temp_mean=("temperature_2m", "mean"),
        temp_max=("temperature_2m", "max"),
        temp_min=("temperature_2m", "min"),
        apparent_temp_max=("apparent_temperature", "max"),
        humidity_mean=("relative_humidity_2m", "mean"),
        rain_sum_mm=("precipitation", lambda s: s.sum(min_count=1)),
        wind_max_kmh=("wind_speed_10m", "max"),
        pressure_mean_hpa=("surface_pressure", "mean"),
        cloud_cover_mean_pct=("cloud_cover", "mean"),
        wind_gusts_max_kmh=("wind_gusts_10m", "max"),
        weather_obs_count=("temperature_2m", "count"),
    )


def aggregate_daily_air_quality(air_quality_hourly_df, today_ist=None):
    """Aggregate complete-day hourly air-quality rows into one row per (date, city)."""
    if air_quality_hourly_df.empty:
        raise ValueError("No raw air-quality rows found; run weather_ingestion_dag first")
    complete = _filter_complete_days(air_quality_hourly_df, today_ist=today_ist)
    if complete.empty:
        raise ValueError("No complete-day air-quality rows available")
    complete = _mask_out_of_range(complete, AIR_QUALITY_HOURLY_VARS)
    return complete.groupby(["date", "city"], as_index=False).agg(
        pm25_mean=("pm2_5", "mean"),
        pm10_mean=("pm10", "mean"),
        no2_mean=("nitrogen_dioxide", "mean"),
        ozone_max=("ozone", "max"),
        aqi_max=("us_aqi", "max"),
        co_mean=("carbon_monoxide", "mean"),
        so2_mean=("sulphur_dioxide", "mean"),
        dust_max=("dust", "max"),
        uv_index_max=("uv_index", "max"),
        aq_obs_count=("us_aqi", "count"),
    )


def add_feature_flags(merged_df, config=DEFAULT_SCORING_CONFIG, dq_config=DEFAULT_DQ_CONFIG):
    """Compute calendar-aware rolling features, completeness, DoD/WoW changes, and flags."""
    if merged_df.empty:
        raise ValueError("No matching daily weather and air-quality rows after join")

    frames = []
    for city_name, group in merged_df.groupby("city", sort=True):
        group = group.sort_values("date").copy()
        observed_dates = set(group["date"])
        min_date = group["date"].min()
        max_date = group["date"].max()
        calendar_dates = [d.date() for d in pd.date_range(min_date, max_date, freq="D")]

        # Reindex to continuous calendar days so rolling windows and shifts never jump across missing dates.
        cal_df = pd.DataFrame({"date": calendar_dates}).merge(group, on="date", how="left")
        cal_df["city"] = city_name

        for optional_col in (
            "pressure_mean_hpa",
            "cloud_cover_mean_pct",
            "wind_gusts_max_kmh",
            "co_mean",
            "so2_mean",
            "dust_max",
            "uv_index_max",
        ):
            if optional_col not in cal_df.columns:
                cal_df[optional_col] = np.nan

        if "weather_obs_count" not in cal_df.columns:
            cal_df["weather_obs_count"] = np.where(cal_df["temp_mean"].notna(), dq_config.expected_hours_per_day, 0)
        if "aq_obs_count" not in cal_df.columns:
            cal_df["aq_obs_count"] = np.where(cal_df["aqi_max"].notna(), dq_config.expected_hours_per_day, 0)

        cal_df["weather_obs_count"] = pd.to_numeric(cal_df["weather_obs_count"], errors="coerce").fillna(0).astype(int)
        cal_df["aq_obs_count"] = pd.to_numeric(cal_df["aq_obs_count"], errors="coerce").fillna(0).astype(int)
        min_obs = np.minimum(cal_df["weather_obs_count"], cal_df["aq_obs_count"])
        cal_df["data_completeness_pct"] = np.clip(
            min_obs / float(dq_config.expected_hours_per_day) * 100.0, 0.0, 100.0
        ).round(2)

        cal_df["aqi_category"] = cal_df["aqi_max"].apply(classify_aqi_category)
        cal_df["pm25_7d_avg"] = cal_df["pm25_mean"].rolling(
            7, min_periods=dq_config.pm25_rolling_min_periods
        ).mean()
        cal_df["pm25_prev_7d_avg"] = cal_df["pm25_7d_avg"].shift(7)

        cal_df["temp_dod_change"] = cal_df["temp_mean"] - cal_df["temp_mean"].shift(1)
        cal_df["temp_wow_change"] = cal_df["temp_mean"] - cal_df["temp_mean"].shift(7)
        cal_df["pm25_dod_change"] = cal_df["pm25_mean"] - cal_df["pm25_mean"].shift(1)
        cal_df["pm25_wow_change"] = cal_df["pm25_mean"] - cal_df["pm25_mean"].shift(7)

        has_pm25_windows = cal_df["pm25_7d_avg"].notna() & cal_df["pm25_prev_7d_avg"].notna()
        cal_df["pm25_rising_flag"] = pd.Series(
            np.where(
                has_pm25_windows,
                (cal_df["pm25_7d_avg"] > config.pm25_rising_ratio * cal_df["pm25_prev_7d_avg"]).astype(int),
                pd.NA,
            ),
            index=cal_df.index,
            dtype="Int64",
        )

        apparent = pd.to_numeric(cal_df["apparent_temp_max"], errors="coerce")
        cal_df["heat_level"] = pd.Series(
            np.where(
                apparent.isna(),
                pd.NA,
                np.where(
                    apparent >= config.heat_level_2_threshold,
                    2,
                    np.where(apparent >= config.heat_level_1_threshold, 1, 0),
                ),
            ),
            index=cal_df.index,
            dtype="Int64",
        )

        rain = pd.to_numeric(cal_df["rain_sum_mm"], errors="coerce")
        cal_df["rain_flag"] = pd.Series(
            np.where(rain.isna(), pd.NA, (rain >= config.rain_threshold_mm).astype(int)),
            index=cal_df.index,
            dtype="Int64",
        )

        humidity = pd.to_numeric(cal_df["humidity_mean"], errors="coerce")
        cal_df["humid_flag"] = pd.Series(
            np.where(humidity.isna(), pd.NA, (humidity >= config.humidity_threshold_pct).astype(int)),
            index=cal_df.index,
            dtype="Int64",
        )

        cal_df = cal_df[cal_df["date"].isin(observed_dates)].copy()
        frames.append(cal_df)

    result = pd.concat(frames, ignore_index=True).sort_values(["city", "date"]).reset_index(drop=True)
    return result[list(FEATURE_COLUMNS)]


def build_daily_features(
    weather_hourly_df,
    air_quality_hourly_df,
    today_ist=None,
    config=DEFAULT_SCORING_CONFIG,
    dq_config=DEFAULT_DQ_CONFIG,
):
    """Aggregate complete-day hourly weather & air-quality rows into daily city features."""
    daily_weather = aggregate_daily_weather(weather_hourly_df, today_ist=today_ist)
    daily_aq = aggregate_daily_air_quality(air_quality_hourly_df, today_ist=today_ist)
    merged = pd.merge(daily_weather, daily_aq, on=["date", "city"], how="outer")
    return add_feature_flags(merged, config=config, dq_config=dq_config)


def _aqi_to_points(aqi_val, config):
    if pd.isna(aqi_val):
        return pd.NA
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


def _describe_contributing_factors(row, status):
    if status != "OK":
        missing_parts = [
            col for col in SCORE_COMPONENT_COLUMNS if pd.isna(row[col])
        ]
        if missing_parts:
            return f"Insufficient data (missing components: {', '.join(missing_parts)})"
        return f"Insufficient data (completeness {row['data_completeness_pct']:.1f}% below threshold)"
    factors = []
    if int(row["aqi_points"]) > 0:
        factors.append(f"AQI +{int(row['aqi_points'])}")
    if int(row["pm25_trend_points"]) > 0:
        factors.append(f"PM2.5 rising +{int(row['pm25_trend_points'])}")
    if int(row["heat_points"]) > 0:
        factors.append(f"Heat +{int(row['heat_points'])}")
    if int(row["rain_points"]) > 0:
        factors.append(f"Rain +{int(row['rain_points'])}")
    if int(row["humidity_points"]) > 0:
        factors.append(f"Humidity +{int(row['humidity_points'])}")
    return ", ".join(factors) if factors else "Baseline (no elevated thresholds triggered)"


def score_city_snapshot(
    latest_df,
    config=DEFAULT_SCORING_CONFIG,
    dq_config=DEFAULT_DQ_CONFIG,
    run_date=None,
):
    """Score city feature rows on a 0-9 risk scale without treating missing components as zero risk."""
    if latest_df.empty:
        raise ValueError("No feature rows found; run weather_features_dag first")

    scored = latest_df.copy()
    if "data_completeness_pct" in scored.columns:
        completeness = pd.to_numeric(scored["data_completeness_pct"], errors="coerce").fillna(0.0)
    else:
        completeness = pd.Series(100.0, index=scored.index)
    scored["data_completeness_pct"] = completeness

    aqi_series = pd.to_numeric(scored["aqi_max"], errors="coerce")
    pm25_flag = pd.to_numeric(scored["pm25_rising_flag"], errors="coerce")
    heat_series = pd.to_numeric(scored["heat_level"], errors="coerce")
    rain_series = pd.to_numeric(scored["rain_flag"], errors="coerce")
    humid_series = pd.to_numeric(scored["humid_flag"], errors="coerce")

    scored["aqi_points"] = pd.Series(
        [_aqi_to_points(v, config) for v in aqi_series], index=scored.index, dtype="Int64"
    )
    scored["pm25_trend_points"] = pd.Series(
        np.where(pm25_flag.notna(), pm25_flag * config.pm25_trend_points, pd.NA),
        index=scored.index,
        dtype="Int64",
    )
    scored["heat_points"] = pd.Series(
        np.where(heat_series.notna(), heat_series, pd.NA),
        index=scored.index,
        dtype="Int64",
    )
    scored["rain_points"] = pd.Series(
        np.where(rain_series.notna(), rain_series * config.rain_points, pd.NA),
        index=scored.index,
        dtype="Int64",
    )
    scored["humidity_points"] = pd.Series(
        np.where(humid_series.notna(), humid_series * config.humidity_points, pd.NA),
        index=scored.index,
        dtype="Int64",
    )

    all_components_present = (
        scored["aqi_points"].notna()
        & scored["pm25_trend_points"].notna()
        & scored["heat_points"].notna()
        & scored["rain_points"].notna()
        & scored["humidity_points"].notna()
    )
    has_required_data = all_components_present & (completeness >= dq_config.min_completeness_for_score)

    raw_total = pd.Series(pd.NA, index=scored.index, dtype="Int64")
    if all_components_present.any():
        sums = (
            scored.loc[all_components_present, list(SCORE_COMPONENT_COLUMNS)]
            .astype(int)
            .sum(axis=1)
            .astype(int)
        )
        if (sums > config.max_score).any() or (sums < config.min_score).any():
            raise ValueError(
                f"Calculated city risk_score is outside the required {config.min_score}-{config.max_score} range"
            )
        raw_total.loc[all_components_present] = sums

    scored["score_status"] = np.where(has_required_data, "OK", "INSUFFICIENT_DATA")
    scored["risk_score"] = pd.Series(
        np.where(has_required_data, raw_total, pd.NA),
        index=scored.index,
        dtype="Int64",
    )
    scored["risk_category"] = [
        classify_risk_category(score, status)
        for score, status in zip(scored["risk_score"], scored["score_status"])
    ]
    scored["score_confidence"] = np.where(
        ~has_required_data,
        "Low",
        np.where(completeness >= dq_config.high_confidence_completeness, "High", "Medium"),
    )
    scored["contributing_factors"] = [
        _describe_contributing_factors(row, row["score_status"])
        for _, row in scored.iterrows()
    ]

    if "date" in scored.columns and "score_date" not in scored.columns:
        scored["score_date"] = scored["date"]
    scored["run_date"] = run_date if run_date is not None else ist_today()

    city_coords = {c["name"]: (c["latitude"], c["longitude"]) for c in load_cities()}
    scored["latitude"] = scored["city"].map(lambda c: city_coords.get(c, (np.nan, np.nan))[0])
    scored["longitude"] = scored["city"].map(lambda c: city_coords.get(c, (np.nan, np.nan))[1])

    return scored[
        [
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
    ].copy()


def score_historical_cities(
    features_df,
    config=DEFAULT_SCORING_CONFIG,
    dq_config=DEFAULT_DQ_CONFIG,
    run_date=None,
):
    """Score all historical feature rows in weather_features_final for city_score_history."""
    scored = score_city_snapshot(
        features_df,
        config=config,
        dq_config=dq_config,
        run_date=run_date,
    )
    scored = scored.rename(columns={"score_date": "observation_date"})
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
    return scored[cols].sort_values(["observation_date", "city"]).reset_index(drop=True)


def ensure_city_score_history_schema(postgres_hook):
    """Safely create or migrate city_score_history without losing existing rows or fabricating metrics."""
    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS city_score_history (
                observation_date DATE NOT NULL,
                run_date DATE NOT NULL,
                city TEXT NOT NULL,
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
                PRIMARY KEY (observation_date, city)
            );
            """
        )
        cursor.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'city_score_history';
            """
        )
        existing_cols = {row[0] for row in cursor.fetchall()}

        if "observation_date" not in existing_cols:
            cursor.execute("ALTER TABLE city_score_history ADD COLUMN observation_date DATE;")
            cursor.execute("UPDATE city_score_history SET observation_date = run_date WHERE observation_date IS NULL;")
            cursor.execute("ALTER TABLE city_score_history ALTER COLUMN observation_date SET NOT NULL;")

        for ddl in (
            "ALTER TABLE city_score_history DROP CONSTRAINT IF EXISTS city_score_history_risk_score_check;",
            "ALTER TABLE city_score_history ALTER COLUMN risk_score DROP NOT NULL;",
            "ALTER TABLE city_score_history ADD CONSTRAINT city_score_history_risk_score_check CHECK (risk_score IS NULL OR risk_score BETWEEN 0 AND 9);",
            "ALTER TABLE city_score_history ADD COLUMN IF NOT EXISTS risk_category TEXT;",
            "ALTER TABLE city_score_history ADD COLUMN IF NOT EXISTS score_status TEXT;",
            "ALTER TABLE city_score_history ADD COLUMN IF NOT EXISTS score_confidence TEXT;",
            "ALTER TABLE city_score_history ADD COLUMN IF NOT EXISTS data_completeness_pct DOUBLE PRECISION;",
            "ALTER TABLE city_score_history ADD COLUMN IF NOT EXISTS contributing_factors TEXT;",
            "ALTER TABLE city_score_history ALTER COLUMN data_completeness_pct DROP NOT NULL;",
            "ALTER TABLE city_score_history ALTER COLUMN aqi_points DROP NOT NULL;",
            "ALTER TABLE city_score_history ALTER COLUMN pm25_trend_points DROP NOT NULL;",
            "ALTER TABLE city_score_history ALTER COLUMN heat_points DROP NOT NULL;",
            "ALTER TABLE city_score_history ALTER COLUMN rain_points DROP NOT NULL;",
            "ALTER TABLE city_score_history ALTER COLUMN humidity_points DROP NOT NULL;",
        ):
            cursor.execute(ddl)

        # Repair both unmigrated rows AND previously-migrated rows that received buggy default
        # risk_category='Moderate', data_completeness_pct=100.0, or score_confidence='Medium'.
        cursor.execute(
            """
            UPDATE city_score_history
            SET risk_category = CASE
                    WHEN risk_score IS NULL THEN 'Insufficient Data'
                    WHEN risk_score <= 2 THEN 'Low'
                    WHEN risk_score <= 4 THEN 'Moderate'
                    WHEN risk_score <= 6 THEN 'High'
                    ELSE 'Severe'
                END,
                score_status = CASE
                    WHEN risk_score IS NULL THEN 'INSUFFICIENT_DATA'
                    ELSE 'LEGACY_MIGRATED'
                END,
                score_confidence = 'Unknown',
                data_completeness_pct = NULL,
                contributing_factors = 'Migrated legacy row (completeness not recorded in prior schema)'
            WHERE contributing_factors IN (
                      'Migrated historical score',
                      'Migrated legacy row (completeness not recorded in prior schema)'
                  )
               OR score_status IN ('LEGACY_MIGRATED')
               OR risk_category IS NULL
               OR score_status IS NULL
               OR score_confidence IS NULL
               OR contributing_factors IS NULL;
            """
        )
        cursor.execute(
            """
            UPDATE city_score_history
            SET risk_category = CASE
                    WHEN risk_score IS NULL THEN 'Insufficient Data'
                    WHEN risk_score <= 2 THEN 'Low'
                    WHEN risk_score <= 4 THEN 'Moderate'
                    WHEN risk_score <= 6 THEN 'High'
                    ELSE 'Severe'
                END
            WHERE risk_category IS DISTINCT FROM (
                CASE
                    WHEN risk_score IS NULL THEN 'Insufficient Data'
                    WHEN risk_score <= 2 THEN 'Low'
                    WHEN risk_score <= 4 THEN 'Moderate'
                    WHEN risk_score <= 6 THEN 'High'
                    ELSE 'Severe'
                END
            );
            """
        )

        cursor.execute(
            """
            SELECT kcu.column_name, tc.constraint_name
            FROM information_schema.table_constraints AS tc
            JOIN information_schema.key_column_usage AS kcu
              ON tc.constraint_name = kcu.constraint_name
             AND tc.table_schema = kcu.table_schema
            WHERE tc.table_schema = 'public'
              AND tc.table_name = 'city_score_history'
              AND tc.constraint_type = 'PRIMARY KEY'
            ORDER BY kcu.ordinal_position;
            """
        )
        pk_rows = cursor.fetchall()
        pk_cols = [r[0] for r in pk_rows]
        if pk_cols != ["observation_date", "city"]:
            if pk_rows:
                constraint_name = pk_rows[0][1]
                cursor.execute(f'ALTER TABLE city_score_history DROP CONSTRAINT "{constraint_name}";')
            cursor.execute(
                """
                DELETE FROM city_score_history a
                USING city_score_history b
                WHERE a.ctid < b.ctid
                  AND a.observation_date = b.observation_date
                  AND a.city = b.city;
                """
            )
            cursor.execute("ALTER TABLE city_score_history ADD PRIMARY KEY (observation_date, city);")

        cursor.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_city_score_history_city_date
                ON city_score_history (city, observation_date DESC);
            """
        )
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def ensure_readonly_analytics_role(postgres_hook):
    """Ensure read-only Metabase DB account exists on both new and upgraded deployments."""
    ro_user = os.environ.get("METABASE_ANALYTICS_USER", "metabase_ro").strip()
    ro_pass = os.environ.get("METABASE_ANALYTICS_PASSWORD", "").strip()
    if not ro_user or not ro_pass:
        return False

    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT current_user, current_database();")
        owner, db_name = cursor.fetchone()
        cursor.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (ro_user,))
        if cursor.fetchone() is None:
            cursor.execute(f'CREATE ROLE "{ro_user}" LOGIN PASSWORD %s;', (ro_pass,))
        else:
            cursor.execute(f'ALTER ROLE "{ro_user}" WITH LOGIN PASSWORD %s;', (ro_pass,))
        cursor.execute(f'GRANT CONNECT ON DATABASE "{db_name}" TO "{ro_user}";')
        cursor.execute(f'GRANT USAGE ON SCHEMA public TO "{ro_user}";')
        cursor.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA public TO "{ro_user}";')
        cursor.execute(
            f'ALTER DEFAULT PRIVILEGES FOR ROLE "{owner}" IN SCHEMA public GRANT SELECT ON TABLES TO "{ro_user}";'
        )
        connection.commit()
        return True
    except Exception as exc:
        connection.rollback()
        LOGGER.warning("Could not ensure read-only analytics role '%s': %s", ro_user, exc)
        return False
    finally:
        cursor.close()
        connection.close()


def compute_kpis_from_frames(
    api_metrics_df,
    dq_reports_df,
    features_df,
    scores_df,
    live_df,
    run_date=None,
    cities=None,
    db_duplicate_count=None,
    db_duplicate_check_failed=False,
    historical_days=None,
    now_ist=None,
    dq_config=DEFAULT_DQ_CONFIG,
):
    """Compute measurable business & technical KPIs from actual pipeline results without fabricating defaults."""
    ref_date = run_date if run_date is not None else ist_today()
    ref_now = now_ist if now_ist is not None else ist_now()
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=IST)

    lookback_days = int(
        historical_days if historical_days is not None else get_historical_lookback_days()
    )
    city_list = tuple(cities) if cities is not None else load_cities()
    expected_city_names = [c["name"] for c in city_list]
    expected_city_count = len(expected_city_names)

    if api_metrics_df is not None and not api_metrics_df.empty:
        eval_df = api_metrics_df
        if "processing_status" in eval_df.columns:
            terminal = eval_df[eval_df["processing_status"].isin(["SUCCESS", "FAILED"])]
        else:
            terminal = eval_df
        if terminal.empty:
            api_success_pct = np.nan
        else:
            stage_series = terminal["success"].astype(bool).copy()
            for col in ("http_success", "parse_success", "validation_success", "db_ingestion_success"):
                if col in terminal.columns:
                    # All 4 stages must be True (neither False nor NULL) to count as terminal end-to-end success.
                    stage_series = stage_series & (terminal[col] == True)  # noqa: E712
            api_success_pct = round(float(stage_series.mean() * 100.0), 2)
    else:
        api_success_pct = np.nan

    if dq_reports_df is not None and not dq_reports_df.empty:
        comp_series = pd.to_numeric(dq_reports_df["completeness_pct"], errors="coerce").dropna()
        hourly_completeness = round(float(comp_series.mean()), 2) if not comp_series.empty else np.nan
        dq_db_dups = int(
            pd.to_numeric(dq_reports_df["duplicate_records_count"], errors="coerce").fillna(0).sum()
        )
    else:
        hourly_completeness = np.nan
        dq_db_dups = None

    # Keep DB duplicate count strictly separate from source/ingestion duplicates, and report
    # NO_DATA (NaN) if the DB duplicate check failed rather than falling back to 0.
    if db_duplicate_check_failed:
        duplicate_records = np.nan
    elif db_duplicate_count is not None:
        duplicate_records = float(db_duplicate_count)
    elif dq_db_dups is not None:
        duplicate_records = float(dq_db_dups)
    else:
        duplicate_records = np.nan

    if scores_df is not None and not scores_df.empty:
        cities_monitored = int(scores_df["city"].nunique())
        cities_monitored_pct = (
            round(cities_monitored / expected_city_count * 100.0, 2) if expected_city_count else np.nan
        )
        daily_score_coverage = float(
            int((scores_df["score_status"] == "OK").sum())
            if "score_status" in scores_df.columns
            else int(scores_df["risk_score"].notna().sum())
        )
    else:
        cities_monitored_pct = np.nan
        daily_score_coverage = np.nan

    if features_df is not None and not features_df.empty and expected_city_count > 0:
        f_df = features_df.copy()
        f_dates = pd.to_datetime(f_df["date"], errors="coerce").dt.date
        window_start = ref_date - timedelta(days=lookback_days)
        window_end = ref_date - timedelta(days=1)
        valid_mask = f_dates.notna() & (f_dates >= window_start) & (f_dates <= window_end)
        if "data_completeness_pct" in f_df.columns:
            comp_vals = pd.to_numeric(f_df["data_completeness_pct"], errors="coerce")
            valid_mask = valid_mask & comp_vals.notna() & (comp_vals >= dq_config.min_completeness_for_score)
        valid_features = f_df.loc[valid_mask].assign(_d=f_dates.loc[valid_mask])
        city_day_counts = valid_features.groupby("city")["_d"].nunique().to_dict()
        per_city_days = [int(city_day_counts.get(city_name, 0)) for city_name in expected_city_names]
        historical_days_actual = float(min(per_city_days))
    else:
        historical_days_actual = np.nan

    # Compute live polling interval from actual API execution timestamps (recorded_at) for weather_live_dag.
    live_polling_interval = np.nan
    if (
        api_metrics_df is not None
        and not api_metrics_df.empty
        and {"recorded_at", "dag_id", "dataset_name", "success"}.issubset(api_metrics_df.columns)
    ):
        live_polls = api_metrics_df[
            (api_metrics_df["dag_id"] == "weather_live_dag")
            & (api_metrics_df["dataset_name"] == "weather_live")
            & (api_metrics_df["success"].astype(bool))
        ]
        if len(live_polls) >= 2:
            exec_ts = pd.to_datetime(live_polls["recorded_at"], utc=True).sort_values().drop_duplicates()
            diffs = exec_ts.diff().dt.total_seconds().dropna() / 60.0
            if not diffs.empty:
                live_polling_interval = round(float(diffs.median()), 2)

    if live_df is not None and not live_df.empty and "is_stale_or_mismatched" in live_df.columns:
        live_copy = live_df.copy()
        live_copy["_obs_ts"] = pd.to_datetime(live_copy["observed_at"], utc=True, errors="coerce")
        latest_live = live_copy.sort_values("_obs_ts").groupby("city", as_index=False).last()
        age_minutes = (pd.Timestamp(ref_now).tz_convert("UTC") - latest_live["_obs_ts"]).dt.total_seconds() / 60.0
        dynamically_stale = age_minutes.isna() | (age_minutes > float(dq_config.live_stale_minutes))
        is_healthy = (~latest_live["is_stale_or_mismatched"].astype(bool)) & (~dynamically_stale)
        live_sync_health_pct = round(float(is_healthy.mean() * 100.0), 2)
    else:
        live_sync_health_pct = np.nan

    rows = [
        (
            "api_ingestion_success_rate_pct",
            api_success_pct,
            99.0,
            "%",
            "pipeline_api_metrics",
            "End-to-end stage success (HTTP, parse, validation, and DB ingestion) / COUNT(*) * 100",
            "NO_DATA" if pd.isna(api_success_pct) else ("MET" if api_success_pct >= 99.0 else "BELOW_TARGET"),
        ),
        (
            "hourly_data_completeness_pct",
            hourly_completeness,
            95.0,
            "%",
            "data_quality_reports",
            f"AVG(completeness_pct) against expected {lookback_days}-day x 24h calendar",
            "NO_DATA" if pd.isna(hourly_completeness) else ("MET" if hourly_completeness >= 95.0 else "BELOW_TARGET"),
        ),
        (
            "cities_monitored_pct",
            cities_monitored_pct,
            100.0,
            "%",
            "city_risk_scores",
            f"COUNT(DISTINCT city) / {expected_city_count} * 100",
            "NO_DATA" if pd.isna(cities_monitored_pct) else ("MET" if cities_monitored_pct >= 100.0 else "BELOW_TARGET"),
        ),
        (
            "live_polling_interval_minutes",
            live_polling_interval,
            15.0,
            "minutes",
            "pipeline_api_metrics",
            "Median minutes between consecutive successful weather_live_dag API executions (recorded_at)",
            "NO_DATA" if pd.isna(live_polling_interval) else ("MET" if live_polling_interval <= 15.0 else "BELOW_TARGET"),
        ),
        (
            "live_timestamp_sync_health_pct",
            live_sync_health_pct,
            95.0,
            "%",
            "weather_live_readings",
            "Percentage of cities with latest live reading dynamically fresh (<=90m) and synchronized",
            "NO_DATA" if pd.isna(live_sync_health_pct) else ("MET" if live_sync_health_pct >= 95.0 else "BELOW_TARGET"),
        ),
        (
            "duplicate_database_records",
            duplicate_records,
            0.0,
            "count",
            "city_score_history + core tables",
            "Direct PostgreSQL duplicate-key count (separated from source API payload duplicates)",
            "NO_DATA" if pd.isna(duplicate_records) else ("MET" if duplicate_records == 0 else "BELOW_TARGET"),
        ),
        (
            "daily_risk_score_coverage_cities",
            daily_score_coverage,
            float(expected_city_count),
            "cities",
            "city_risk_scores",
            "COUNT(*) WHERE score_status = 'OK'",
            "NO_DATA" if pd.isna(daily_score_coverage) else ("MET" if daily_score_coverage >= expected_city_count else "BELOW_TARGET"),
        ),
        (
            "historical_data_coverage_days",
            historical_days_actual,
            float(lookback_days),
            "days",
            "weather_features_final",
            f"MIN(COUNT(DISTINCT date)) of valid complete days (>=75% completeness) within {lookback_days}-day window across all {expected_city_count} cities",
            "NO_DATA" if pd.isna(historical_days_actual) else ("MET" if historical_days_actual >= lookback_days else "BELOW_TARGET"),
        ),
    ]

    return pd.DataFrame(
        [
            {
                "run_date": ref_date,
                "kpi_name": name,
                "actual_value": val,
                "target_value": target,
                "unit": unit,
                "source_table": source_table,
                "formula": formula,
                "kpi_status": status,
            }
            for name, val, target, unit, source_table, formula, status in rows
        ]
    )
