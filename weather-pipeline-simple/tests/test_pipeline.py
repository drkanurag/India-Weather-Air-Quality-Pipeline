from datetime import date, datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_DIR / "dags"
METABASE_DIR = PROJECT_DIR / "metabase"
SCRIPTS_DIR = PROJECT_DIR / "scripts"
for path_dir in (DAGS_DIR, METABASE_DIR, SCRIPTS_DIR):
    if str(path_dir) not in sys.path:
        sys.path.insert(0, str(path_dir))

from analytics_utils import (  # noqa: E402
    detect_environmental_anomalies,
    forecast_pm25_next_day,
    parse_7d_weather_forecast,
)
from pipeline_utils import (  # noqa: E402
    AIR_QUALITY_CURRENT_VARS,
    AIR_QUALITY_HOURLY_VARS,
    CITIES,
    DEFAULT_DQ_CONFIG,
    DEFAULT_SCORING_CONFIG,
    FEATURE_COLUMNS,
    IST,
    WEATHER_CURRENT_VARS,
    WEATHER_ENDPOINT,
    WEATHER_HOURLY_VARS,
    _http_session,
    add_feature_flags,
    build_daily_features,
    build_feature_create_sql,
    classify_aqi_category,
    classify_risk_category,
    compute_kpis_from_frames,
    dataframe_records,
    deduplicate_hourly_frame,
    ensure_city_score_history_schema,
    fetch_open_meteo_json,
    fetch_open_meteo_with_metrics,
    finalize_api_metric,
    get_historical_lookback_days,
    load_cities,
    parse_open_meteo_response,
    replace_table,
    save_dataframe,
    score_city_snapshot,
    score_historical_cities,
    synchronize_live_readings,
    upsert_table,
    validate_and_clean_live_frame,
    validate_csv_dataframe,
    validate_hourly_dataset,
)
from setup_metabase import (  # noqa: E402
    DASHBOARD_NAME,
    REQUIRED_FIELDS,
    build_field_filter_tag,
    card_definitions,
    dashboard_parameters,
    ensure_database,
)
import capture_platform_screenshots as browser_verification  # noqa: E402
from verify_dag_run import validate_dag_run  # noqa: E402


class PipelineUtilsTests(unittest.TestCase):
    def test_cities_match_plan_and_configurable(self):
        self.assertEqual(len(CITIES), 8)
        expected_names = {
            "Delhi",
            "Mumbai",
            "Bengaluru",
            "Chennai",
            "Kolkata",
            "Hyderabad",
            "Pune",
            "Ahmedabad",
        }
        self.assertEqual({c["name"] for c in CITIES}, expected_names)
        for city in CITIES:
            self.assertTrue(6.0 <= city["latitude"] <= 38.0)
            self.assertTrue(68.0 <= city["longitude"] <= 98.0)

        with patch.dict(
            os.environ,
            {"PIPELINE_CITIES_JSON": '[{"name": "Jaipur", "latitude": 26.9124, "longitude": 75.7873}]'},
        ):
            custom = load_cities()
            self.assertEqual(len(custom), 1)
            self.assertEqual(custom[0]["name"], "Jaipur")

    def test_http_session_retry_and_backoff_config(self):
        session = _http_session()
        adapter = session.get_adapter("https://")
        self.assertEqual(adapter.max_retries.total, 2)
        self.assertEqual(adapter.max_retries.connect, 2)
        self.assertEqual(adapter.max_retries.read, 2)
        self.assertEqual(adapter.max_retries.backoff_factor, 1.0)
        self.assertIn(429, adapter.max_retries.status_forcelist)
        self.assertIn(503, adapter.max_retries.status_forcelist)
        self.assertNotIn(400, adapter.max_retries.status_forcelist)
        self.assertTrue(adapter.max_retries.respect_retry_after_header)
        with patch("pipeline_utils.time.sleep") as sleep:
            response = MagicMock()
            response.headers = {"Retry-After": "120"}
            self.assertTrue(adapter.max_retries.sleep_for_retry(response))
            sleep.assert_called_once_with(10)

    def test_fetch_open_meteo_with_metrics_success_and_http_400_reason(self):
        mock_ok = MagicMock()
        mock_ok.status_code = 200
        mock_ok.json.return_value = [{"hourly": {"time": []}} for _ in range(8)]
        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.get.return_value = mock_ok

        with patch("pipeline_utils._http_session", return_value=mock_session):
            payload, metric = fetch_open_meteo_with_metrics(
                WEATHER_ENDPOINT, {"hourly": "temperature_2m"}, dataset_name="weather_hourly"
            )
            self.assertEqual(mock_session.get.call_args.kwargs["timeout"], (5, 25))
            self.assertEqual(len(payload), 8)
            self.assertTrue(metric["http_success"])
            self.assertEqual(metric["processing_status"], "PENDING")
            self.assertFalse(metric["success"])
            self.assertEqual(metric["http_status"], 200)
            self.assertEqual(metric["records_fetched"], 8)
            finalized = finalize_api_metric(
                metric, parse_success=True, validation_success=True, db_ingestion_success=True
            )
            self.assertEqual(finalized["processing_status"], "SUCCESS")
            self.assertTrue(finalized["success"])

        mock_err = MagicMock()
        mock_err.status_code = 400
        mock_err.json.return_value = {
            "error": True,
            "reason": "Parameter 'hourly' contains unknown variable",
        }
        mock_session.get.reset_mock()
        mock_session.get.return_value = mock_err

        with patch("pipeline_utils._http_session", return_value=mock_session):
            with self.assertRaisesRegex(
                ValueError, "Parameter 'hourly' contains unknown variable"
            ) as ctx:
                fetch_open_meteo_json(WEATHER_ENDPOINT, {"hourly": "invalid_var"})
            self.assertFalse(ctx.exception.api_metric["success"])
            self.assertEqual(ctx.exception.api_metric["http_status"], 400)
            self.assertEqual(mock_session.get.call_count, 1)

        mock_session.get.side_effect = TimeoutError("connection timed out")
        with patch("pipeline_utils._http_session", return_value=mock_session):
            with self.assertRaisesRegex(TimeoutError, "connection timed out") as ctx:
                fetch_open_meteo_with_metrics(WEATHER_ENDPOINT, {"hourly": "temperature_2m"})
        self.assertFalse(ctx.exception.api_metric["http_success"])
        self.assertIn("connection timed out", ctx.exception.api_metric["error_reason"])

    def test_live_ingestion_propagates_weather_api_failure(self):
        from weather_live_dag import fetch_live_readings

        with (
            patch("weather_live_dag.PostgresHook"),
            patch("weather_live_dag.fetch_open_meteo_with_metrics", side_effect=TimeoutError("API timed out")),
            patch("weather_live_dag.send_pipeline_alert"),
        ):
            with self.assertRaisesRegex(TimeoutError, "API timed out"):
                fetch_live_readings()

    def test_parse_open_meteo_response_and_drop_future_hours(self):
        now_ist = datetime(2026, 12, 10, 10, 0, tzinfo=IST)
        times = [
            "2026-12-10T08:00",
            "2026-12-10T10:00",
            "2026-12-10T12:00",
        ]
        payload = [
            {
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "hourly": {
                    "time": times,
                    "temperature_2m": [20.0 + idx, 22.0 + idx, 25.0 + idx],
                    "relative_humidity_2m": [60.0, None, 50.0],
                    "apparent_temperature": [21.0, 23.0, 26.0],
                    "precipitation": [0.0, 1.5, 0.0],
                    "wind_speed_10m": [5.0, 6.0, 7.0],
                    "surface_pressure": [1012.0, 1011.5, 1011.0],
                    "cloud_cover": [10.0, 20.0, 30.0],
                    "wind_gusts_10m": [12.0, 14.0, 16.0],
                },
            }
            for idx, city in enumerate(CITIES)
        ]

        df = parse_open_meteo_response(payload, WEATHER_HOURLY_VARS, mode="hourly", now_ist=now_ist)
        self.assertEqual(len(df), 16)
        self.assertTrue((df["observed_at"] <= pd.Timestamp(now_ist)).all())
        delhi_10 = df[(df["city"] == "Delhi") & (df["observed_at"] == pd.Timestamp("2026-12-10T10:00+05:30"))]
        self.assertTrue(delhi_10["relative_humidity_2m"].isna().all())

    def test_parse_open_meteo_response_rejects_errors_and_bad_lengths(self):
        now_ist = datetime(2026, 12, 10, 10, 0, tzinfo=IST)
        bad_payload = [{"error": True, "reason": "Rate limit exceeded"}] + [
            {"hourly": {"time": [], **{col: [] for col in AIR_QUALITY_HOURLY_VARS}}}
            for _ in range(7)
        ]
        with self.assertRaisesRegex(ValueError, "Rate limit exceeded"):
            parse_open_meteo_response(bad_payload, AIR_QUALITY_HOURLY_VARS, mode="hourly", now_ist=now_ist)

        mismatch_payload = [
            {
                "hourly": {
                    "time": ["2026-12-10T08:00", "2026-12-10T09:00"],
                    "pm10": [10.0],
                    **{col: [5.0, 6.0] for col in AIR_QUALITY_HOURLY_VARS if col != "pm10"},
                }
            }
            for _ in range(8)
        ]
        with self.assertRaisesRegex(ValueError, "Length mismatch"):
            parse_open_meteo_response(mismatch_payload, AIR_QUALITY_HOURLY_VARS, mode="hourly", now_ist=now_ist)

    def test_duplicate_detection_and_data_quality_checks(self):
        now_ist = datetime(2026, 12, 10, 12, 0, tzinfo=IST)
        today_ist = date(2026, 12, 10)
        rows = []
        for city in CITIES:
            for hour in range(24):
                rows.append(
                    {
                        "observed_at": datetime(2026, 12, 9, hour, 0, tzinfo=IST),
                        "city": city["name"],
                        "temperature_2m": 25.0,
                        "relative_humidity_2m": 60.0,
                        "apparent_temperature": 26.0,
                        "precipitation": 0.0,
                        "wind_speed_10m": 8.0,
                        "surface_pressure": 1012.0,
                        "cloud_cover": 20.0,
                        "wind_gusts_10m": 15.0,
                    }
                )
        # Inject duplicate, out-of-range temperature, and future timestamp for Delhi.
        rows.append(dict(rows[0]))
        rows[1]["temperature_2m"] = 99.0
        rows.append(
            {
                "observed_at": datetime(2026, 12, 10, 18, 0, tzinfo=IST),
                "city": "Delhi",
                "temperature_2m": 28.0,
                "relative_humidity_2m": 55.0,
                "apparent_temperature": 29.0,
                "precipitation": 0.0,
                "wind_speed_10m": 10.0,
                "surface_pressure": 1011.0,
                "cloud_cover": 25.0,
                "wind_gusts_10m": 18.0,
            }
        )
        raw_df = pd.DataFrame(rows)
        report_df, summary = validate_hourly_dataset(
            raw_df,
            "weather_raw_hourly",
            WEATHER_HOURLY_VARS,
            now_ist=now_ist,
            today_ist=today_ist,
            expected_days=1,
            ingestion_duplicates_detected=3,
        )
        self.assertEqual(summary["duplicate_records_count"], 1)
        self.assertEqual(summary["ingestion_duplicates_detected"], 3)
        self.assertEqual(summary["out_of_range_count"], 1)
        self.assertEqual(summary["future_timestamp_count"], 1)
        self.assertEqual(summary["quality_status"], "CRITICAL_FAIL")
        self.assertEqual(len(report_df), 8)

        # Full standardised 90-day calendar expectation detects missing dates even if only 1 day is present.
        cal_report, cal_summary = validate_hourly_dataset(
            raw_df,
            "weather_raw_hourly",
            WEATHER_HOURLY_VARS,
            now_ist=now_ist,
            today_ist=today_ist,
        )
        self.assertEqual(cal_summary["missing_dates_count"], (get_historical_lookback_days() - 1) * 8)
        self.assertEqual(
            int(cal_report["expected_complete_day_rows"].sum()),
            get_historical_lookback_days() * 24 * 8,
        )
        self.assertLess(cal_summary["completeness_pct"], 5.0)
        self.assertEqual(cal_summary["quality_status"], "CRITICAL_FAIL")

        deduped, dup_count = deduplicate_hourly_frame(raw_df)
        self.assertEqual(dup_count, 1)
        self.assertEqual(len(deduped), len(raw_df) - 1)

        live_raw = pd.DataFrame(
            [
                {
                    "observed_at": datetime(2026, 12, 10, 11, 45, tzinfo=IST),
                    "city": "Delhi",
                    **{k: (1012.0 if k == "surface_pressure" else 25.0) for k in WEATHER_CURRENT_VARS},
                },
                {
                    "observed_at": datetime(2026, 12, 10, 11, 45, tzinfo=IST),
                    "city": "Delhi",
                    **{k: (1012.0 if k == "surface_pressure" else (99.0 if k == "temperature_2m" else 25.0)) for k in WEATHER_CURRENT_VARS},
                },
            ]
        )
        live_cleaned, live_dups = validate_and_clean_live_frame(live_raw, WEATHER_CURRENT_VARS)
        self.assertEqual(live_dups, 1)
        self.assertEqual(len(live_cleaned), 1)
        self.assertEqual(int(live_cleaned.iloc[0]["invalid_values_count"]), 1)
        self.assertTrue(pd.isna(live_cleaned.iloc[0]["temperature_2m"]))

    def test_timestamp_synchronisation_tolerance_and_stale_flagging(self):
        ref_now = datetime(2026, 12, 10, 12, 0, tzinfo=IST)
        w_df = pd.DataFrame(
            [
                {
                    "observed_at": datetime(2026, 12, 10, 11, 45, tzinfo=IST),
                    "city": "Delhi",
                    **{k: 25.0 for k in WEATHER_CURRENT_VARS},
                },
                {
                    "observed_at": datetime(2026, 12, 10, 11, 45, tzinfo=IST),
                    "city": "Mumbai",
                    **{k: 30.0 for k in WEATHER_CURRENT_VARS},
                },
                {
                    "observed_at": datetime(2026, 12, 10, 9, 0, tzinfo=IST),
                    "city": "Pune",
                    **{k: 22.0 for k in WEATHER_CURRENT_VARS},
                },
            ]
        )
        aq_df = pd.DataFrame(
            [
                {
                    "observed_at": datetime(2026, 12, 10, 11, 0, tzinfo=IST),
                    "city": "Delhi",
                    **{k: 80.0 for k in AIR_QUALITY_CURRENT_VARS},
                },
                {
                    "observed_at": datetime(2026, 12, 10, 9, 30, tzinfo=IST),
                    "city": "Mumbai",
                    **{k: 60.0 for k in AIR_QUALITY_CURRENT_VARS},
                },
                {
                    "observed_at": datetime(2026, 12, 10, 9, 0, tzinfo=IST),
                    "city": "Pune",
                    **{k: 50.0 for k in AIR_QUALITY_CURRENT_VARS},
                },
            ]
        )
        synced = synchronize_live_readings(
            w_df, aq_df, tolerance_minutes=60.0, stale_minutes=90.0, now_ist=ref_now
        ).set_index("city")
        self.assertEqual(synced.loc["Delhi", "sync_status"], "AQ_TOLERANCE_LAG")
        self.assertFalse(synced.loc["Delhi", "is_stale_or_mismatched"])
        self.assertEqual(synced.loc["Mumbai", "sync_status"], "STALE_AND_MISMATCHED")
        self.assertTrue(synced.loc["Mumbai", "is_stale_or_mismatched"])
        self.assertEqual(synced.loc["Pune", "sync_status"], "STALE")
        self.assertTrue(synced.loc["Pune", "is_stale_or_mismatched"])

    def test_aqi_and_risk_category_boundaries(self):
        aqi_cases = [
            (50, "Good"),
            (51, "Moderate"),
            (100, "Moderate"),
            (101, "Unhealthy for Sensitive Groups"),
            (150, "Unhealthy for Sensitive Groups"),
            (151, "Unhealthy"),
            (200, "Unhealthy"),
            (201, "Very Unhealthy"),
            (300, "Very Unhealthy"),
            (301, "Hazardous"),
        ]
        for value, expected in aqi_cases:
            self.assertEqual(classify_aqi_category(value), expected)
        self.assertIsNone(classify_aqi_category(np.nan))

        risk_cases = [
            (0, "OK", "Low"),
            (2, "OK", "Low"),
            (3, "OK", "Moderate"),
            (4, "OK", "Moderate"),
            (5, "OK", "High"),
            (6, "OK", "High"),
            (7, "OK", "Severe"),
            (9, "OK", "Severe"),
            (None, "INSUFFICIENT_DATA", "Insufficient Data"),
        ]
        for score, status, expected in risk_cases:
            self.assertEqual(classify_risk_category(score, status), expected)

    def test_daily_aggregation_calendar_rolling_and_missing_values(self):
        today_ist = date(2026, 12, 20)
        weather_rows = []
        aq_rows = []
        # Create 19 days, omitting day_offset == 10 to test calendar-aware shifting across gaps.
        for day_offset in range(20):
            if day_offset == 10:
                continue
            day = date(2026, 12, 1) + timedelta(days=day_offset)
            for hour in range(24):
                ts = datetime(day.year, day.month, day.day, hour, 0, tzinfo=IST)
                is_last_complete = day_offset == 18
                weather_rows.append(
                    {
                        "observed_at": ts,
                        "city": "Delhi",
                        "temperature_2m": 999.0 if (is_last_complete and hour == 0) else (32.0 if is_last_complete else 30.0),
                        "relative_humidity_2m": 80.0 if is_last_complete else 50.0,
                        "apparent_temperature": 40.0 if is_last_complete else 35.0,
                        "precipitation": 1.0 if is_last_complete else 0.0,
                        "wind_speed_10m": 12.0,
                        "surface_pressure": 1012.0,
                        "cloud_cover": 30.0,
                        "wind_gusts_10m": 20.0,
                    }
                )
                aq_rows.append(
                    {
                        "observed_at": ts,
                        "city": "Delhi",
                        "pm10": 80.0,
                        "pm2_5": 65.0 if day_offset >= 12 else 40.0,
                        "nitrogen_dioxide": 25.0,
                        "ozone": 45.0,
                        "us_aqi": 155.0,
                        "carbon_monoxide": 500.0,
                        "sulphur_dioxide": 12.0,
                        "dust": 40.0,
                        "uv_index": 5.0,
                    }
                )

        features = build_daily_features(
            pd.DataFrame(weather_rows),
            pd.DataFrame(aq_rows),
            today_ist=today_ist,
        )
        self.assertEqual(list(features.columns), list(FEATURE_COLUMNS))
        self.assertNotIn(today_ist, set(features["date"]))
        self.assertEqual(len(features), 18)

        latest = features.sort_values("date").iloc[-1]
        self.assertEqual(latest["heat_level"], 2)
        self.assertEqual(latest["rain_flag"], 1)
        self.assertEqual(latest["humid_flag"], 1)
        self.assertEqual(latest["pm25_rising_flag"], 1)
        # Out-of-range 999.0 C at hour 0 is masked to NaN during transformation, leaving 23 valid hours.
        self.assertEqual(latest["weather_obs_count"], 23)
        self.assertLessEqual(latest["temp_max"], 32.0)
        self.assertAlmostEqual(latest["data_completeness_pct"], round(23 / 24 * 100.0, 2))
        self.assertAlmostEqual(latest["temp_dod_change"], 2.0)
        self.assertAlmostEqual(latest["dust_max"], 40.0)

        # Verify genuine zero rain vs unavailable rain.
        merged_missing = pd.DataFrame(
            [
                {
                    "date": date(2026, 12, 1),
                    "city": "Pune",
                    "temp_mean": 25.0,
                    "temp_max": 28.0,
                    "temp_min": 21.0,
                    "apparent_temp_max": np.nan,
                    "humidity_mean": np.nan,
                    "rain_sum_mm": np.nan,
                    "wind_max_kmh": 10.0,
                    "pm25_mean": 20.0,
                    "pm10_mean": 40.0,
                    "no2_mean": 10.0,
                    "ozone_max": 30.0,
                    "aqi_max": 50.0,
                    "weather_obs_count": 24,
                    "aq_obs_count": 24,
                }
            ]
        )
        flagged = add_feature_flags(merged_missing)
        self.assertTrue(pd.isna(flagged.iloc[0]["rain_flag"]))
        self.assertTrue(pd.isna(flagged.iloc[0]["heat_level"]))
        self.assertTrue(pd.isna(flagged.iloc[0]["pm25_rising_flag"]))

    def test_scoring_min_max_insufficient_data_and_history(self):
        df = pd.DataFrame(
            [
                {
                    "date": date(2026, 12, 8),
                    "city": "MaxRisk",
                    "aqi_max": 250.0,
                    "pm25_mean": 120.0,
                    "apparent_temp_max": 42.0,
                    "rain_sum_mm": 25.0,
                    "pm25_rising_flag": 1,
                    "heat_level": 2,
                    "rain_flag": 1,
                    "humid_flag": 1,
                    "data_completeness_pct": 100.0,
                },
                {
                    "date": date(2026, 12, 9),
                    "city": "MinRisk",
                    "aqi_max": 40.0,
                    "pm25_mean": 15.0,
                    "apparent_temp_max": 28.0,
                    "rain_sum_mm": 0.0,
                    "pm25_rising_flag": 0,
                    "heat_level": 0,
                    "rain_flag": 0,
                    "humid_flag": 0,
                    "data_completeness_pct": 100.0,
                },
                {
                    "date": date(2026, 12, 9),
                    "city": "MissingAqi",
                    "aqi_max": np.nan,
                    "pm25_mean": np.nan,
                    "apparent_temp_max": 30.0,
                    "rain_sum_mm": 0.0,
                    "pm25_rising_flag": 0,
                    "heat_level": 0,
                    "rain_flag": 0,
                    "humid_flag": 0,
                    "data_completeness_pct": 100.0,
                },
                {
                    "date": date(2026, 12, 9),
                    "city": "MissingRain",
                    "aqi_max": 120.0,
                    "pm25_mean": 45.0,
                    "apparent_temp_max": 30.0,
                    "rain_sum_mm": np.nan,
                    "pm25_rising_flag": 0,
                    "heat_level": 0,
                    "rain_flag": np.nan,
                    "humid_flag": 0,
                    "data_completeness_pct": 100.0,
                },
                {
                    "date": date(2026, 12, 9),
                    "city": "LowCompleteness",
                    "aqi_max": 40.0,
                    "pm25_mean": 15.0,
                    "apparent_temp_max": 28.0,
                    "rain_sum_mm": 0.0,
                    "pm25_rising_flag": 0,
                    "heat_level": 0,
                    "rain_flag": 0,
                    "humid_flag": 0,
                    "data_completeness_pct": 50.0,
                },
            ]
        )
        scores = score_city_snapshot(df, DEFAULT_SCORING_CONFIG, DEFAULT_DQ_CONFIG).set_index("city")
        self.assertEqual(scores.loc["MaxRisk", "risk_score"], 9)
        self.assertEqual(scores.loc["MaxRisk", "risk_category"], "Severe")
        self.assertEqual(scores.loc["MinRisk", "risk_score"], 0)
        self.assertEqual(scores.loc["MinRisk", "risk_category"], "Low")
        self.assertTrue(pd.isna(scores.loc["MissingAqi", "risk_score"]))
        self.assertEqual(scores.loc["MissingAqi", "score_status"], "INSUFFICIENT_DATA")
        self.assertEqual(scores.loc["MissingAqi", "risk_category"], "Insufficient Data")
        # Unavailable component (rain_flag=NaN) must remain missing (pd.NA), never zero-filled risk.
        self.assertTrue(pd.isna(scores.loc["MissingRain", "rain_points"]))
        self.assertTrue(pd.isna(scores.loc["MissingRain", "risk_score"]))
        self.assertEqual(scores.loc["MissingRain", "score_status"], "INSUFFICIENT_DATA")
        self.assertTrue(pd.isna(scores.loc["LowCompleteness", "risk_score"]))

        hist = score_historical_cities(df)
        self.assertEqual(len(hist), 5)
        self.assertIn("observation_date", hist.columns)
        self.assertIn("run_date", hist.columns)

    def test_legacy_score_history_migration_preserves_risk_category_without_fabricating_completeness(self):
        mock_cursor = MagicMock()
        # Simulate legacy schema columns & PK on run_date, city.
        mock_cursor.fetchall.side_effect = [
            [("run_date",), ("city",), ("risk_score",)],
            [("run_date", "city_score_history_pkey"), ("city", "city_score_history_pkey")],
        ]
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_hook = MagicMock()
        mock_hook.get_conn.return_value = mock_conn

        ensure_city_score_history_schema(mock_hook)
        executed_sql = "\n".join(str(call.args[0]) for call in mock_cursor.execute.call_args_list)
        self.assertIn("WHEN risk_score <= 2 THEN 'Low'", executed_sql)
        self.assertIn("LEGACY_MIGRATED", executed_sql)
        self.assertIn("Migrated historical score", executed_sql)
        self.assertNotIn("COALESCE(data_completeness_pct, 100.0)", executed_sql)
        mock_conn.commit.assert_called_once()

    def test_configurable_historical_lookback_and_stage_telemetry_regression(self):
        with patch.dict(os.environ, {"PIPELINE_HISTORICAL_DAYS": "60"}):
            self.assertEqual(get_historical_lookback_days(), 60)
        with patch.dict(os.environ, {"PIPELINE_HISTORICAL_DAYS": "120"}):
            with self.assertRaisesRegex(ValueError, "PIPELINE_HISTORICAL_DAYS"):
                get_historical_lookback_days()

        base_metric = {"http_success": True, "parse_success": True, "validation_success": True}
        pending_db = finalize_api_metric(base_metric)
        self.assertFalse(pending_db["success"])
        self.assertEqual(pending_db["processing_status"], "PENDING")

        failed_db = finalize_api_metric(base_metric, db_ingestion_success=False, error_reason="DB write failed")
        self.assertFalse(failed_db["success"])
        self.assertEqual(failed_db["processing_status"], "FAILED")
        self.assertFalse(failed_db["db_ingestion_success"])

        ok_metric = finalize_api_metric(base_metric, db_ingestion_success=True)
        self.assertTrue(ok_metric["success"])
        self.assertEqual(ok_metric["processing_status"], "SUCCESS")

        # Incomplete PENDING metrics must not be counted as successful API ingestion runs.
        pending_only = pd.DataFrame(
            [{"processing_status": "PENDING", "http_success": True, "parse_success": True, "validation_success": True, "db_ingestion_success": None, "success": False}]
        )
        pending_kpis = compute_kpis_from_frames(
            pending_only, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
        ).set_index("kpi_name")
        self.assertEqual(pending_kpis.loc["api_ingestion_success_rate_pct", "kpi_status"], "NO_DATA")

    def test_scoring_dag_failed_duplicate_check_returns_none_not_zero(self):
        import weather_scoring_dag as wsd

        bad_hook = MagicMock()
        bad_hook.get_pandas_df.side_effect = RuntimeError("PostgreSQL connection refused")
        self.assertIsNone(wsd._count_direct_db_duplicates(bad_hook))

        # Even if dq_reports_df exists with 0, db_duplicate_check_failed=True MUST report NO_DATA (NaN).
        dq_ok = pd.DataFrame({"completeness_pct": [99.0], "duplicate_records_count": [0]})
        kpis = compute_kpis_from_frames(
            pd.DataFrame(), dq_ok, pd.DataFrame(), pd.DataFrame(), pd.DataFrame(),
            db_duplicate_count=None,
            db_duplicate_check_failed=True,
        ).set_index("kpi_name")
        self.assertEqual(kpis.loc["duplicate_database_records", "kpi_status"], "NO_DATA")
        self.assertTrue(pd.isna(kpis.loc["duplicate_database_records", "actual_value"]))

    def test_database_transactions_and_csv_export(self):
        mock_cursor = MagicMock()
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_hook = MagicMock()
        mock_hook.get_conn.return_value = mock_conn

        with patch("pipeline_utils.execute_values") as mock_exec_values:
            replace_table(mock_hook, "CREATE TABLE t();", "INSERT INTO t VALUES %s", [(1, "Delhi")])
            mock_exec_values.assert_called_once()
            mock_conn.commit.assert_called_once()

            upsert_table(mock_hook, "CREATE TABLE t();", "INSERT INTO t VALUES %s ON CONFLICT DO NOTHING", [(1, "Delhi")])
            self.assertEqual(mock_conn.commit.call_count, 2)

        with self.assertRaisesRegex(ValueError, "empty CSV"):
            save_dataframe(pd.DataFrame(), "raw/empty.csv")

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch("file_store.DATA_DIR", tmpdir):
                out_path = save_dataframe(pd.DataFrame([{"city": "Delhi", "risk_score": 5}]), "scores/test.csv")
                self.assertTrue(Path(out_path).exists())
                loaded = pd.read_csv(out_path)
                self.assertEqual(loaded.loc[0, "city"], "Delhi")

        # Strict CSV validator catches missing columns, bad dates, inf values, and duplicate keys.
        bad_anom = pd.DataFrame(
            [
                {
                    "date": "not-a-date",
                    "city": "Delhi",
                    "metric_name": "pm25_mean",
                    "observed_value": np.inf,
                    "baseline_mean": 40.0,
                    "baseline_std": 5.0,
                    "z_score": 3.0,
                    "anomaly_direction": "HIGH",
                }
            ]
        )
        with self.assertRaises(ValueError):
            validate_csv_dataframe(bad_anom, "analytics/environmental_anomalies_2026-12-11.csv")

        good_anom = bad_anom.copy()
        good_anom["date"] = "2026-12-10"
        good_anom["observed_value"] = 95.0
        self.assertTrue(validate_csv_dataframe(good_anom, "analytics/environmental_anomalies_2026-12-11.csv")["spec_matched"])

    def test_kpi_calculation_accuracy(self):
        api_df = pd.DataFrame(
            {
                "recorded_at": [
                    datetime(2026, 12, 10, 10, 0, tzinfo=IST),
                    datetime(2026, 12, 10, 10, 15, tzinfo=IST),
                    datetime(2026, 12, 10, 10, 30, tzinfo=IST),
                    datetime(2026, 12, 10, 6, 0, tzinfo=IST),
                ],
                "dag_id": ["weather_live_dag", "weather_live_dag", "weather_live_dag", "weather_ingestion_dag"],
                "dataset_name": ["weather_live", "weather_live", "weather_live", "weather_hourly"],
                "http_success": [True, True, True, True],
                "parse_success": [True, True, True, True],
                "validation_success": [True, True, True, True],
                "db_ingestion_success": [True, True, True, False],
                "success": [True, True, True, True],
            }
        )
        dq_df = pd.DataFrame(
            {
                "completeness_pct": [96.0, 98.0],
                "duplicate_records_count": [0, 0],
                # Source API duplicates cleaned before DB load must NOT be counted as DB duplicates.
                "ingestion_duplicates_detected": [5, 3],
            }
        )
        lookback = get_historical_lookback_days()
        feat_rows = [
            {
                "date": date(2026, 12, 10) - timedelta(days=i),
                "city": c["name"],
                "data_completeness_pct": 100.0,
            }
            for c in CITIES
            for i in range(1, lookback + 1)
        ]
        features_df = pd.DataFrame(feat_rows)
        scores_df = pd.DataFrame(
            [{"city": c["name"], "risk_score": 3, "score_status": "OK"} for c in CITIES]
        )
        ref_now = datetime(2026, 12, 10, 10, 45, tzinfo=IST)
        live_df = pd.DataFrame(
            {
                "observed_at": [datetime(2026, 12, 10, 10, 30, tzinfo=IST)],
                "city": ["Delhi"],
                "is_stale_or_mismatched": [False],
            }
        )
        kpis = compute_kpis_from_frames(
            api_df,
            dq_df,
            features_df,
            scores_df,
            live_df,
            run_date=date(2026, 12, 10),
            db_duplicate_count=0,
            now_ist=ref_now,
        ).set_index("kpi_name")
        # Row 4 had http_success=True, db_ingestion_success=False -> treated as failure (3/4 = 75%).
        self.assertEqual(kpis.loc["api_ingestion_success_rate_pct", "actual_value"], 75.0)
        self.assertEqual(kpis.loc["api_ingestion_success_rate_pct", "kpi_status"], "BELOW_TARGET")
        self.assertEqual(kpis.loc["hourly_data_completeness_pct", "kpi_status"], "MET")
        self.assertEqual(kpis.loc["cities_monitored_pct", "actual_value"], 100.0)
        self.assertEqual(kpis.loc["live_polling_interval_minutes", "actual_value"], 15.0)
        self.assertEqual(kpis.loc["live_timestamp_sync_health_pct", "actual_value"], 100.0)
        # DB duplicates = 0 even though 8 source API payload duplicates were stripped before DB load.
        self.assertEqual(kpis.loc["duplicate_database_records", "actual_value"], 0.0)
        self.assertEqual(kpis.loc["historical_data_coverage_days", "actual_value"], float(lookback))
        self.assertEqual(kpis.loc["historical_data_coverage_days", "kpi_status"], "MET")

        # Dynamic freshness check: 5-hour-old live row must be treated stale even if stored flag is False.
        stale_kpis = compute_kpis_from_frames(
            api_df, dq_df, features_df, scores_df, live_df,
            run_date=date(2026, 12, 10), db_duplicate_count=0,
            now_ist=datetime(2026, 12, 10, 16, 0, tzinfo=IST),
        ).set_index("kpi_name")
        self.assertEqual(stale_kpis.loc["live_timestamp_sync_health_pct", "actual_value"], 0.0)

        # Incomplete rows (<75%) inside lookback window must not count toward complete historical coverage.
        incomplete_features = features_df.copy()
        incomplete_features.loc[
            (incomplete_features["city"] == "Pune") & (incomplete_features["date"] < date(2026, 12, 5)),
            "data_completeness_pct",
        ] = 40.0
        partial_kpis = compute_kpis_from_frames(
            pd.DataFrame(), pd.DataFrame(), incomplete_features, pd.DataFrame(), pd.DataFrame(),
            run_date=date(2026, 12, 10), now_ist=ref_now,
        ).set_index("kpi_name")
        self.assertEqual(partial_kpis.loc["historical_data_coverage_days", "actual_value"], 5.0)
        self.assertEqual(partial_kpis.loc["historical_data_coverage_days", "kpi_status"], "BELOW_TARGET")
        # Unavailable KPIs must report NO_DATA (NaN), not 0 or MET.
        self.assertEqual(partial_kpis.loc["api_ingestion_success_rate_pct", "kpi_status"], "NO_DATA")
        self.assertTrue(pd.isna(partial_kpis.loc["api_ingestion_success_rate_pct", "actual_value"]))
        self.assertEqual(partial_kpis.loc["live_polling_interval_minutes", "kpi_status"], "NO_DATA")

    def test_dataframe_records_converts_nulls_and_numpy_types(self):
        df = pd.DataFrame(
            {
                "city": ["Delhi"],
                "pm25_mean": [np.nan],
                "temp_mean": [np.float64(24.5)],
                "observed_at": [pd.Timestamp("2026-12-10T05:00:00+05:30")],
            }
        )
        records = dataframe_records(df)
        self.assertEqual(len(records), 1)
        self.assertIsNone(records[0][1])
        self.assertIsInstance(records[0][2], float)
        self.assertEqual(type(records[0][3]).__name__, "datetime")

    def test_metabase_dashboard_and_field_filter_mappings(self):
        self.assertEqual(DASHBOARD_NAME, "India Environmental Intelligence Dashboard")
        city_tag = build_field_filter_tag("city-aqi", "city", "City", 42, "string/=")
        self.assertEqual(city_tag["type"], "dimension")
        self.assertEqual(city_tag["widget-type"], "string/=")
        self.assertEqual(city_tag["dimension"], ["field", 42, None])

        fake_field_ids = {pair: idx + 1 for idx, pair in enumerate(REQUIRED_FIELDS)}
        cards = card_definitions(1, fake_field_ids)
        # 8 KPI cards + 12 core charts + 3 DQ cards + 1 Geo Map + 3 Analytics cards = 27 cards.
        self.assertEqual(len(cards), 27)
        self.assertFalse(any(card["display"] == "pivot" for card in cards))
        self.assertTrue(any(card["display"] == "map" for card in cards))
        live_cards = [c for c in cards if c["name"].startswith("5. ") or c["name"].startswith("7. ")]
        for lc in live_cards:
            self.assertIn("NOT is_stale_or_mismatched", lc["dataset_query"]["native"]["query"])
        # Optional analytics cards are skipped cleanly when optional tables are absent.
        core_only_cards = card_definitions(1, fake_field_ids, available_tables={"weather_features_final"})
        self.assertEqual(len(core_only_cards), 24)
        param_ids = {p["id"] for p in dashboard_parameters()}
        self.assertEqual(param_ids, {"city-param", "date-param", "risk-cat-param", "aqi-cat-param"})
        for card in cards:
            for mapping in card["parameter_mappings"]:
                self.assertIn(mapping["parameter_id"], param_ids)
                self.assertEqual(mapping["target"][0], "dimension")

        # Existing Metabase DB connections created under a superuser must be updated to metabase_ro.
        with patch("setup_metabase.api_request") as mock_api:
            mock_api.side_effect = [
                {"data": [{"id": 7, "name": "Weather Pipeline DB", "details": {"dbname": "weather_pipeline_db", "user": "airflow"}}]},
                {},
                {},
            ]
            db_id = ensure_database("http://127.0.0.1:3000", "tok", "metabase_ro", "secret_ro")
            self.assertEqual(db_id, 7)
            put_call = mock_api.call_args_list[1]
            self.assertEqual(put_call.args[1], "PUT")
            self.assertEqual(put_call.args[2], "/api/database/7")
            self.assertEqual(put_call.kwargs["payload"]["details"]["user"], "metabase_ro")

    def test_build_feature_create_sql_contains_all_columns_and_pk(self):
        ddl = build_feature_create_sql("weather_features_final", primary_key=("date", "city"))
        self.assertIn("CREATE TABLE IF NOT EXISTS weather_features_final", ddl)
        self.assertIn("PRIMARY KEY (date, city)", ddl)

        col_lines = [
            line.strip().split()[0]
            for line in ddl.splitlines()[1:-1]
            if not line.strip().startswith("PRIMARY KEY")
        ]
        self.assertEqual(col_lines, list(FEATURE_COLUMNS))

    def test_optional_analytics_forecast_and_anomalies(self):
        forecast_payload = [
            {
                "daily": {
                    "time": ["2026-12-11", "2026-12-12"],
                    "temperature_2m_max": [25.0, 26.0],
                    "temperature_2m_min": [12.0, 13.0],
                    "apparent_temperature_max": [24.0, 25.0],
                    "precipitation_sum": [0.0, 2.0],
                    "wind_speed_10m_max": [10.0, 11.0],
                }
            }
            for _ in range(8)
        ]
        f_df = parse_7d_weather_forecast(forecast_payload)
        self.assertEqual(len(f_df), 16)
        self.assertTrue(f_df["is_forecast"].all())

        rows = []
        for i in range(30):
            rows.append(
                {
                    "date": date(2026, 11, 1) + timedelta(days=i),
                    "city": "Delhi",
                    "pm25_mean": 300.0 if i == 29 else 40.0 + (i % 4),
                    "pm25_7d_avg": 45.0,
                    "temp_mean": 25.0 + (i % 3),
                    "temp_max": 30.0,
                    "humidity_mean": 60.0,
                    "wind_max_kmh": 10.0,
                    "aqi_max": 350.0 if i == 29 else 80.0 + (i % 5),
                }
            )
        hist_df = pd.DataFrame(rows)
        ml_preds = forecast_pm25_next_day(hist_df)
        self.assertEqual(len(ml_preds), 1)
        self.assertTrue(ml_preds.iloc[0]["is_forecast"])
        self.assertGreater(int(ml_preds.iloc[0]["val_rows"]), 0)
        self.assertIn(
            ml_preds.iloc[0]["model_name"],
            {
                "persistence",
                "moving_avg_7d",
                "damped_persistence",
                *(f"ridge_np_alpha_{a}" for a in (1, 5, 20, 50, 100)),
            },
        )

        anomalies = detect_environmental_anomalies(hist_df)
        self.assertFalse(anomalies.empty)
        self.assertIn("pm25_mean", set(anomalies["metric_name"]))

        # Missing/incomplete calendar dates must not cause day t to pair with t+2 or leak incomplete observations.
        gapped_rows = [
            {
                "date": date(2026, 11, 1) + timedelta(days=i),
                "city": "Mumbai",
                "pm25_mean": 40.0 + i,
                "pm25_7d_avg": 45.0,
                "temp_mean": 28.0,
                "humidity_mean": 65.0,
                "wind_max_kmh": 12.0,
                "data_completeness_pct": 30.0 if i in (10, 20) else 100.0,
            }
            for i in range(30)
            if i != 15
        ]
        gapped_preds = forecast_pm25_next_day(pd.DataFrame(gapped_rows), min_rows=10)
        self.assertEqual(len(gapped_preds), 1)
        # Out of 29 rows, i in (10, 20) are dropped for <75% completeness and i=15 is missing, breaking 6 consecutive pairs.
        self.assertLess(int(gapped_preds.iloc[0]["train_rows"] + gapped_preds.iloc[0]["test_rows"]), 25)

    def test_end_to_end_pipeline_integration_flow(self):
        now_ist = datetime(2026, 12, 10, 12, 0, tzinfo=IST)
        today_ist = now_ist.date()
        lookback = get_historical_lookback_days()
        start = datetime.combine(today_ist - timedelta(days=lookback), datetime.min.time(), tzinfo=IST)
        hours = int((now_ist - start).total_seconds() // 3600) + 2
        times = [(start + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(hours)]

        weather_payload = [
            {
                "hourly": {
                    "time": times,
                    "temperature_2m": [24.0 + (idx * 0.8) + (h % 24) * 0.2 for h in range(hours)],
                    "relative_humidity_2m": [60.0 + idx for h in range(hours)],
                    "apparent_temperature": [25.0 + idx for h in range(hours)],
                    "precipitation": [0.0 for _ in range(hours)],
                    "wind_speed_10m": [9.0 + (h % 5) for h in range(hours)],
                    "surface_pressure": [1013.0 for _ in range(hours)],
                    "cloud_cover": [25.0 for _ in range(hours)],
                    "wind_gusts_10m": [16.0 for _ in range(hours)],
                }
            }
            for idx, _ in enumerate(CITIES)
        ]
        aq_payload = [
            {
                "hourly": {
                    "time": times,
                    "pm10": [60.0 + idx * 10 for _ in range(hours)],
                    "pm2_5": [30.0 + idx * 8 + (15.0 if h > hours - 168 else 0.0) for h in range(hours)],
                    "nitrogen_dioxide": [20.0 for _ in range(hours)],
                    "ozone": [35.0 for _ in range(hours)],
                    "us_aqi": [60.0 + idx * 25 for _ in range(hours)],
                    "carbon_monoxide": [450.0 for _ in range(hours)],
                    "sulphur_dioxide": [10.0 for _ in range(hours)],
                    "dust": [30.0 for _ in range(hours)],
                    "uv_index": [4.0 for _ in range(hours)],
                }
            }
            for idx, _ in enumerate(CITIES)
        ]

        w_df = parse_open_meteo_response(weather_payload, WEATHER_HOURLY_VARS, mode="hourly", now_ist=now_ist)
        aq_df = parse_open_meteo_response(aq_payload, AIR_QUALITY_HOURLY_VARS, mode="hourly", now_ist=now_ist)
        w_df, w_dups = deduplicate_hourly_frame(w_df)
        aq_df, aq_dups = deduplicate_hourly_frame(aq_df)
        self.assertEqual(w_dups + aq_dups, 0)

        w_rep, w_sum = validate_hourly_dataset(w_df, "weather_raw_hourly", WEATHER_HOURLY_VARS, now_ist=now_ist, today_ist=today_ist)
        aq_rep, aq_sum = validate_hourly_dataset(aq_df, "air_quality_raw_hourly", AIR_QUALITY_HOURLY_VARS, now_ist=now_ist, today_ist=today_ist)
        self.assertEqual(w_sum["quality_status"], "PASS")
        self.assertEqual(aq_sum["quality_status"], "PASS")

        features = build_daily_features(w_df, aq_df, today_ist=today_ist)
        latest = features.sort_values("date").groupby("city", as_index=False).last()
        scores = score_city_snapshot(latest, run_date=today_ist)
        history = score_historical_cities(features, run_date=today_ist)
        self.assertEqual(len(scores), 8)
        self.assertEqual(len(history), len(features))

        ml_preds = forecast_pm25_next_day(features)
        self.assertEqual(len(ml_preds), 8)

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch("file_store.DATA_DIR", tmpdir):
                csv_file = save_dataframe(scores, "scores/e2e_scores.csv")
                self.assertTrue(Path(csv_file).exists())


class DagStructureTests(unittest.TestCase):
    def test_airflow_dags_match_plan(self):
        os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
        self.assertEqual(dagbag.import_errors, {})

        expected_schedules = {
            "weather_master_pipeline_dag": "30 0 * * *",
            "weather_ingestion_dag": None,
            "weather_data_quality_dag": None,
            "weather_features_dag": None,
            "weather_scoring_dag": None,
            "weather_live_dag": "*/15 * * * *",
            "weather_forecast_analytics_dag": "0 1 * * *",
        }
        expected_edges = {
            "weather_master_pipeline_dag": [
                ("trigger_ingestion", "trigger_data_quality"),
                ("trigger_data_quality", "trigger_features"),
                ("trigger_features", "trigger_scoring"),
            ],
            "weather_ingestion_dag": [
                ("fetch_weather_hourly", "load_to_postgres"),
                ("fetch_air_quality_hourly", "load_to_postgres"),
            ],
            "weather_data_quality_dag": [
                ("validate_weather_quality", "evaluate_api_and_build_report"),
                ("validate_air_quality", "evaluate_api_and_build_report"),
                ("evaluate_api_and_build_report", "gate_downstream_pipeline"),
            ],
            "weather_features_dag": [
                ("compute_daily_weather", "compute_daily_air_quality"),
                ("compute_daily_air_quality", "join_and_add_flags"),
                ("join_and_add_flags", "load_and_export"),
            ],
            "weather_scoring_dag": [
                ("score_latest_rows", "build_latest_snapshot"),
                ("build_latest_snapshot", "build_top_risk_cities"),
                ("build_top_risk_cities", "append_score_history"),
                ("append_score_history", "compute_pipeline_kpis"),
                ("compute_pipeline_kpis", "load_and_export"),
            ],
            "weather_live_dag": [
                ("fetch_live_readings", "append_to_postgres"),
                ("append_to_postgres", "export_live_csv"),
            ],
            "weather_forecast_analytics_dag": [
                ("fetch_7d_weather_forecast", "run_pm25_forecast_and_anomalies"),
                ("run_pm25_forecast_and_anomalies", "export_analytics_csv"),
            ],
        }
        self.assertEqual(set(dagbag.dags.keys()), set(expected_edges.keys()))

        for dag_id, edges in expected_edges.items():
            dag = dagbag.dags[dag_id]
            self.assertEqual(dag.schedule_interval, expected_schedules[dag_id])
            for upstream, downstream in edges:
                self.assertIn(downstream, dag.get_task(upstream).downstream_task_ids)

        master_dag = dagbag.dags["weather_master_pipeline_dag"]
        self.assertEqual(
            master_dag.dagrun_timeout,
            timedelta(minutes=int(os.environ.get("MASTER_DAG_DEADLINE_MINUTES", "30"))),
        )
        self.assertEqual(
            master_dag.get_task("trigger_ingestion").execution_timeout,
            timedelta(minutes=int(os.environ.get("MASTER_CHILD_DAG_TIMEOUT_MINUTES", "20"))),
        )
        for task in master_dag.tasks:
            self.assertIsNotNone(task.execution_timeout)
            self.assertEqual(task.retries, 0)
            self.assertEqual(task.poke_interval, 10)
            self.assertEqual(task.allowed_states, ["success"])
            self.assertEqual(task.failed_states, ["failed"])
            self.assertTrue(task.trigger_run_id.endswith(f"__{task.trigger_dag_id}"))

    def test_ci_mode_disables_only_scheduled_dag_runs(self):
        source = """
import json
from pathlib import Path
import sys
from airflow.models import DagBag
dags_folder = Path.cwd() / "dags"
sys.path.insert(0, str(dags_folder))
dagbag = DagBag(dag_folder=str(dags_folder), include_examples=False)
print(json.dumps({
    dag_id: dagbag.dags[dag_id].schedule_interval
    for dag_id in (
        "weather_master_pipeline_dag",
        "weather_live_dag",
        "weather_forecast_analytics_dag",
    )
}))
"""
        environment = os.environ.copy()
        environment["PIPELINE_CI_MODE"] = "true"
        environment["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
        completed = subprocess.run(
            [sys.executable, "-c", source],
            cwd=PROJECT_DIR,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        schedules = json.loads(completed.stdout.strip().splitlines()[-1])
        self.assertEqual(
            schedules,
            {
                "weather_master_pipeline_dag": None,
                "weather_live_dag": None,
                "weather_forecast_analytics_dag": None,
            },
        )


class DagRunValidationTests(unittest.TestCase):
    dag_id = "weather_forecast_analytics_dag"
    run_id = "manual__forecast-check"
    expected_task_ids = [
        "fetch_7d_weather_forecast",
        "run_pm25_forecast_and_anomalies",
        "export_analytics_csv",
    ]

    def setUp(self):
        self.dag_run = {"dag_id": self.dag_id, "run_id": self.run_id, "state": "success"}
        self.task_instances = [
            {
                "dag_id": self.dag_id,
                "run_id": self.run_id,
                "task_id": task_id,
                "state": "success",
                "try_number": 1,
                "start_date": "2026-12-11T00:00:00+00:00",
                "end_date": "2026-12-11T00:00:01+00:00",
            }
            for task_id in self.expected_task_ids
        ]

    def test_three_successful_forecasting_tasks_pass(self):
        self.assertEqual(
            validate_dag_run(
                self.dag_id,
                self.run_id,
                self.dag_run,
                self.expected_task_ids,
                self.task_instances,
            ),
            [],
        )

    def test_missing_task_fails(self):
        failures = validate_dag_run(
            self.dag_id,
            self.run_id,
            self.dag_run,
            self.expected_task_ids,
            self.task_instances[:-1],
        )
        self.assertTrue(any("missing task instance export_analytics_csv" in item for item in failures))

    def test_failed_task_fails(self):
        failed_tasks = [dict(task) for task in self.task_instances]
        failed_tasks[0]["state"] = "failed"
        failures = validate_dag_run(
            self.dag_id, self.run_id, self.dag_run, self.expected_task_ids, failed_tasks
        )
        self.assertTrue(any("has state 'failed'" in item for item in failures))

    def test_skipped_task_fails(self):
        skipped_tasks = [dict(task) for task in self.task_instances]
        skipped_tasks[0]["state"] = "skipped"
        failures = validate_dag_run(
            self.dag_id, self.run_id, self.dag_run, self.expected_task_ids, skipped_tasks
        )
        self.assertTrue(any("has state 'skipped'" in item for item in failures))

    def test_null_task_state_fails(self):
        null_tasks = [dict(task) for task in self.task_instances]
        null_tasks[0]["state"] = None
        failures = validate_dag_run(
            self.dag_id, self.run_id, self.dag_run, self.expected_task_ids, null_tasks
        )
        self.assertTrue(any("has state None" in item for item in failures))

    def test_incorrect_dag_run_id_fails(self):
        wrong_run = dict(self.dag_run, run_id="manual__different-run")
        failures = validate_dag_run(
            self.dag_id, self.run_id, wrong_run, self.expected_task_ids, self.task_instances
        )
        self.assertTrue(any("does not match returned run" in item for item in failures))


class BrowserVerificationTests(unittest.TestCase):
    def test_browser_console_errors_include_source_location(self):
        handlers = {}
        page = MagicMock()
        page.on.side_effect = lambda event, handler: handlers.__setitem__(event, handler)
        results = {"errors": [], "metabase_asset_csp_events": []}
        browser_verification._track_browser_errors(page, "Metabase", results)
        message = MagicMock(
            type="error",
            location={
                "url": "http://metabase.local/app.js",
                "lineNumber": 12,
                "columnNumber": 4,
            },
            text="blocked inline event handler",
        )

        handlers["console"](message)

        self.assertEqual(
            results["errors"],
            ["Metabase console.error at http://metabase.local/app.js:12:4: blocked inline event handler"],
        )

    def test_metabase_asset_csp_events_are_retained_for_validation(self):
        handlers = {}
        page = MagicMock()
        page.on.side_effect = lambda event, handler: handlers.__setitem__(event, handler)
        results = {"errors": []}
        browser_verification._track_browser_errors(page, "Metabase", results)
        message = MagicMock(
            type="error",
            location={"url": "http://metabase.local/dashboard/2", "lineNumber": 0, "columnNumber": 0},
            text=(
                "Executing inline event handler violates the following Content Security Policy "
                "directive 'script-src 'self''. The action has been blocked."
            ),
        )

        handlers["console"](message)

        self.assertEqual(results["errors"], [])
        self.assertEqual(len(results["metabase_asset_csp_events"]), 1)

    def test_expected_metabase_csp_fallbacks_require_successful_assets(self):
        source = "http://metabase.local/app/dist/"
        event_text = (
            "Executing inline event handler violates the following Content Security Policy directive "
            "'script-src 'self''. The action has been blocked."
        )
        events = [
            f"Metabase console.error at http://metabase.local/dashboard/2:0:0: {event_text}"
            for _ in range(browser_verification.METABASE_ASSET_CSP_EVENT_COUNT)
        ]
        inline_handlers = [
            {
                "tag": "SCRIPT",
                "attribute": "onerror",
                "value": browser_verification.METABASE_ASSET_ERROR_HANDLER,
                "src": f"{source}bundle-{index}.js",
            }
            for index in range(browser_verification.METABASE_ASSET_CSP_EVENT_COUNT)
        ]
        asset_statuses = {handler["src"]: 200 for handler in inline_handlers}

        self.assertTrue(
            browser_verification._is_metabase_asset_fallback_csp_event(
                events, inline_handlers, asset_statuses, "http://metabase.local"
            )
        )

        inline_handlers[0]["value"] = "unexpected-handler"
        self.assertFalse(
            browser_verification._is_metabase_asset_fallback_csp_event(
                events, inline_handlers, asset_statuses, "http://metabase.local"
            )
        )
        inline_handlers[0]["value"] = browser_verification.METABASE_ASSET_ERROR_HANDLER
        asset_statuses[inline_handlers[0]["src"]] = 503
        self.assertFalse(
            browser_verification._is_metabase_asset_fallback_csp_event(
                events, inline_handlers, asset_statuses, "http://metabase.local"
            )
        )

    def _query_record(
        self,
        dashcard_id,
        started,
        completed,
        phase,
        *,
        response_valid=True,
        city_delhi=True,
    ):
        return {
            "dashcard_id": dashcard_id,
            "phase": phase,
            "request_started_monotonic": started,
            "response_completed_monotonic": completed,
            "response_valid": response_valid,
            "city_delhi": city_delhi,
        }

    def _refresh_evidence(self, *, refresh_started=1301, response_valid=True, city_delhi=True):
        records = [
            self._query_record("1", 1001, 1002, "initial", city_delhi=True),
            self._query_record("2", 1001, 1002, "initial", city_delhi=False),
            self._query_record(
                "1",
                refresh_started,
                refresh_started + 1,
                "refresh",
                response_valid=response_valid,
                city_delhi=city_delhi,
            ),
            self._query_record(
                "2",
                refresh_started + 1,
                refresh_started + 2,
                "refresh",
                response_valid=response_valid,
                city_delhi=False,
            ),
        ]
        return browser_verification.evaluate_metabase_refresh(
            records,
            {"1", "2"},
            {"1"},
            "http://metabase.local/dashboard/5?city=Delhi#refresh=300",
            1000,
            1005,
            navigation_changed=False,
        )

    def test_initial_and_genuine_timed_refresh_query_cycles_pass(self):
        checks = self._refresh_evidence()
        self.assertTrue(checks["metabase_initial_queries_completed"])
        self.assertTrue(checks["metabase_auto_refresh_verified"])
        self.assertTrue(checks["metabase_refresh_timing_valid"])
        self.assertTrue(checks["metabase_filter_preserved_after_refresh"])

    def test_delayed_initial_queries_are_not_counted_as_refresh(self):
        records = [
            self._query_record("1", 1001, 1310, "initial", city_delhi=True),
            self._query_record("2", 1001, 1310, "initial", city_delhi=False),
        ]
        checks = browser_verification.evaluate_metabase_refresh(
            records,
            {"1", "2"},
            {"1"},
            "http://metabase.local/dashboard/5?city=Delhi#refresh=300",
            1000,
            1311,
            navigation_changed=False,
        )
        self.assertTrue(checks["metabase_initial_queries_completed"])
        self.assertFalse(checks["metabase_auto_refresh_verified"])
        self.assertFalse(checks["metabase_refresh_timing_valid"])

    def test_delayed_initial_baseline_does_not_shorten_refresh_interval(self):
        records = [
            self._query_record("1", 1001, 1298, "initial", city_delhi=True),
            self._query_record("2", 1001, 1300, "initial", city_delhi=False),
            self._query_record("1", 1305, 1306, "refresh", city_delhi=True),
            self._query_record("2", 1306, 1307, "refresh", city_delhi=False),
        ]
        checks = browser_verification.evaluate_metabase_refresh(
            records,
            {"1", "2"},
            {"1"},
            "http://metabase.local/dashboard/5?city=Delhi#refresh=300",
            1302,
            1302,
            navigation_changed=False,
        )
        self.assertTrue(checks["metabase_initial_queries_completed"])
        self.assertFalse(checks["metabase_auto_refresh_verified"])
        self.assertFalse(checks["metabase_refresh_timing_valid"])

    def test_refresh_outside_timing_window_fails(self):
        checks = self._refresh_evidence(refresh_started=1320)
        self.assertFalse(checks["metabase_auto_refresh_verified"])
        self.assertFalse(checks["metabase_refresh_timing_valid"])

    def test_failed_metabase_query_response_fails_refresh(self):
        checks = self._refresh_evidence(response_valid=False)
        self.assertFalse(checks["metabase_auto_refresh_verified"])
        self.assertFalse(checks["metabase_refresh_timing_valid"])
        self.assertFalse(checks["metabase_filter_preserved_after_refresh"])

    def test_refresh_requires_filter_on_all_city_mapped_cards(self):
        checks = self._refresh_evidence(city_delhi=False)
        self.assertTrue(checks["metabase_auto_refresh_verified"])
        self.assertFalse(checks["metabase_filter_preserved_after_refresh"])

    def test_manual_navigation_cannot_count_as_auto_refresh(self):
        records = [
            self._query_record("1", 1001, 1002, "initial", city_delhi=True),
            self._query_record("2", 1001, 1002, "initial", city_delhi=False),
            self._query_record("1", 1301, 1302, "refresh", city_delhi=True),
            self._query_record("2", 1302, 1303, "refresh", city_delhi=False),
        ]
        checks = browser_verification.evaluate_metabase_refresh(
            records,
            {"1", "2"},
            {"1"},
            "http://metabase.local/dashboard/5?city=Delhi#refresh=300",
            1000,
            1005,
            navigation_changed=True,
        )
        self.assertFalse(checks["metabase_auto_refresh_verified"])
        self.assertFalse(checks["metabase_refresh_timing_valid"])

    def test_query_response_requires_completed_status_and_valid_rows(self):
        valid = {"status": "completed", "data": {"rows": [[1]], "cols": [{"name": "count"}]}}
        failed = {"status": "failed", "error": "query failed"}
        malformed = {"status": "completed", "data": {"rows": [[1, 2]], "cols": [{"name": "count"}]}}
        self.assertEqual(browser_verification._valid_metabase_query_payload(valid), (True, 1, 1))
        self.assertEqual(browser_verification._valid_metabase_query_payload(failed), (False, None, None))
        self.assertEqual(browser_verification._valid_metabase_query_payload(malformed), (False, None, None))

    def test_browser_verification_requires_every_check_and_fresh_screenshot(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            artifact_dir = Path(tmpdir) / "run"
            artifact_dir.mkdir()
            with patch.object(browser_verification, "OUT_DIR", artifact_dir):
                screenshots = []
                for filename in browser_verification.REQUIRED_SCREENSHOTS:
                    screenshot = artifact_dir / filename
                    screenshot.write_bytes(b"fresh-image")
                    screenshots.append(str(screenshot))
                passing_results = {
                    "checks": {name: True for name in browser_verification.REQUIRED_CHECKS},
                    "errors": [],
                    "screenshots": screenshots,
                }
                self.assertEqual(browser_verification.validate_browser_results(passing_results), [])
                self.assertEqual(browser_verification.browser_verification_exit_code(passing_results), 0)

                failing_results = dict(passing_results)
                failing_results["checks"] = dict(passing_results["checks"])
                for check_name in (
                    "metabase_initial_queries_completed",
                    "metabase_auto_refresh_verified",
                    "metabase_refresh_timing_valid",
                    "metabase_filter_preserved_after_refresh",
                ):
                    failing_results["checks"][check_name] = False
                    self.assertEqual(
                        browser_verification.browser_verification_exit_code(failing_results),
                        1,
                    )
                    failing_results["checks"][check_name] = True

                empty_screenshot = artifact_dir / browser_verification.REQUIRED_SCREENSHOTS[0]
                empty_screenshot.write_bytes(b"")
                failures = browser_verification.validate_browser_results(passing_results)
                self.assertTrue(any("missing or empty" in item for item in failures))

    def test_screenshots_from_outside_run_artifact_directory_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            artifact_dir = Path(tmpdir) / "run"
            external_dir = Path(tmpdir) / "previous-run"
            artifact_dir.mkdir()
            external_dir.mkdir()
            screenshots = []
            for filename in browser_verification.REQUIRED_SCREENSHOTS:
                screenshot = external_dir / filename
                screenshot.write_bytes(b"old-image")
                screenshots.append(str(screenshot))
            results = {
                "checks": {name: True for name in browser_verification.REQUIRED_CHECKS},
                "errors": [],
                "screenshots": screenshots,
            }
            with patch.object(browser_verification, "OUT_DIR", artifact_dir):
                failures = browser_verification.validate_browser_results(results)
            self.assertTrue(any("outside this run's artifact directory" in item for item in failures))

    def test_metabase_provisioning_metadata_persistence_and_card_verification(self):
        import json
        import setup_metabase

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_file = Path(tmpdir) / "dashboard_metadata.json"
            setup_metabase.persist_dashboard_metadata(
                metadata_file=meta_file,
                dash_id=9,
                dash_name="India Environmental Intelligence Dashboard",
                total_cards=27,
                total_filters=4,
                refresh_seconds=300,
                pg_conn_kwargs=None,
            )
            saved = json.loads(meta_file.read_text(encoding="utf-8"))
            self.assertEqual(saved["dashboard_id"], 9)
            self.assertEqual(saved["total_cards"], 27)
            self.assertEqual(saved["total_filters"], 4)
            self.assertEqual(saved["provisioning_status"], "ready")
            self.assertNotIn("password", str(saved).lower())
            self.assertNotIn("token", str(saved).lower())

        with patch.object(setup_metabase, "api_request", return_value={"status": "completed"}):
            setup_metabase.verify_dashboard_cards("http://127.0.0.1:3000", "tok", [{"card_id": 101}])

        with patch.object(setup_metabase, "api_request", return_value={"status": "failed", "error": "bad sql"}):
            with self.assertRaises(RuntimeError):
                setup_metabase.verify_dashboard_cards("http://127.0.0.1:3000", "tok", [{"card_id": 101}])

        for check in (
            "frontend_metabase_hub_loaded",
            "frontend_metabase_status_verified",
            "frontend_metabase_dashboard_link_valid",
            "frontend_metabase_navigation_verified",
            "frontend_metabase_fallback_verified",
        ):
            self.assertIn(check, browser_verification.REQUIRED_CHECKS)
        for shot in (
            "web_metabase_hub_desktop.png",
            "web_metabase_hub_mobile.png",
            "metabase_dashboard_opened_from_frontend.png",
        ):
            self.assertIn(shot, browser_verification.REQUIRED_SCREENSHOTS)

        # Duplicate dashboard selection parity in setup_metabase
        dash_pool = [
            {"id": False, "name": "India Environmental Intelligence Dashboard"},
            {"id": 2, "name": "India Environmental Intelligence Dashboard", "archived": True},
            {"id": 5, "name": "India Environmental Intelligence Dashboard"},
            {"id": 8, "name": "India Environmental Intelligence Dashboard"},
        ]
        sel, cnt = setup_metabase.select_dashboard(dash_pool, "India Environmental Intelligence Dashboard", preferred_id=5)
        self.assertEqual(cnt, 2)
        self.assertEqual(sel["id"], 5)
        sel2, _ = setup_metabase.select_dashboard(dash_pool, "India Environmental Intelligence Dashboard", preferred_id=99)
        self.assertEqual(sel2["id"], 8)

    def test_airflow_pip_audit_policy_enforcement(self):
        import check_airflow_pip_audit

        policy = {
            "exceptions": [
                {
                    "advisory_id": "PYSEC-2026-1",
                    "package": "aiohttp",
                    "installed_version": "3.9.5",
                    "reason": "Pinned",
                    "exposure": "Internal",
                    "mitigation": "Loopback",
                    "review_date": "2099-01-01",
                }
            ]
        }
        clean_report = {
            "dependencies": [
                {"name": "aiohttp", "version": "3.9.5", "vulns": [{"id": "PYSEC-2026-1", "fix_versions": ["3.13.4"]}]}
            ]
        }
        ok, unapproved, _ = check_airflow_pip_audit.evaluate_airflow_audit(clean_report, policy)
        self.assertTrue(ok)
        self.assertEqual(unapproved, [])

        bad_report = {
            "dependencies": [
                {"name": "aiohttp", "version": "3.9.5", "vulns": [{"id": "PYSEC-2026-NEW", "fix_versions": ["3.14.0"]}]}
            ]
        }
        ok2, unapproved2, _ = check_airflow_pip_audit.evaluate_airflow_audit(bad_report, policy)
        self.assertFalse(ok2)
        self.assertEqual(len(unapproved2), 1)

        with self.assertRaises(ValueError):
            check_airflow_pip_audit.evaluate_airflow_audit({"dependencies": []}, policy)


if __name__ == "__main__":
    unittest.main()
