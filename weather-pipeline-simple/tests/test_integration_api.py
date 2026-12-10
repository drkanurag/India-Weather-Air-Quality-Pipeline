"""Actual live Open-Meteo API integration tests (enable with RUN_LIVE_API_TESTS=1)."""
import os
from pathlib import Path
import sys
import unittest

PROJECT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_DIR / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from analytics_utils import FORECAST_DAILY_VARS, parse_7d_weather_forecast  # noqa: E402
from pipeline_utils import (  # noqa: E402
    AIR_QUALITY_CURRENT_VARS,
    AIR_QUALITY_ENDPOINT,
    AIR_QUALITY_HOURLY_VARS,
    CITIES,
    OPEN_METEO_FORECAST_MAX_PAST_DAYS,
    WEATHER_CURRENT_VARS,
    WEATHER_ENDPOINT,
    WEATHER_HOURLY_VARS,
    deduplicate_hourly_frame,
    fetch_open_meteo_with_metrics,
    get_historical_lookback_days,
    parse_open_meteo_response,
    synchronize_live_readings,
    validate_and_clean_live_frame,
    validate_hourly_dataset,
)


@unittest.skipUnless(
    os.environ.get("RUN_LIVE_API_TESTS") == "1",
    "Set RUN_LIVE_API_TESTS=1 to run live Open-Meteo API integration checks.",
)
class LiveOpenMeteoApiTests(unittest.TestCase):
    def test_live_hourly_weather_and_air_quality_endpoints(self):
        lookback = get_historical_lookback_days()
        w_payload, w_metric = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {
                "hourly": ",".join(WEATHER_HOURLY_VARS),
                "past_days": lookback,
                "forecast_days": 1,
                "timezone": "Asia/Kolkata",
            },
            dataset_name="weather_hourly",
            mode="hourly",
        )
        self.assertTrue(w_metric["http_success"])
        self.assertEqual(w_metric["http_status"], 200)
        self.assertEqual(len(w_payload), len(CITIES))

        aq_payload, aq_metric = fetch_open_meteo_with_metrics(
            AIR_QUALITY_ENDPOINT,
            {
                "hourly": ",".join(AIR_QUALITY_HOURLY_VARS),
                "past_days": lookback,
                "forecast_days": 1,
                "timezone": "Asia/Kolkata",
            },
            dataset_name="air_quality_hourly",
            mode="hourly",
        )
        self.assertTrue(aq_metric["http_success"])
        self.assertEqual(aq_metric["http_status"], 200)
        self.assertEqual(len(aq_payload), len(CITIES))

        w_df, w_dups = deduplicate_hourly_frame(parse_open_meteo_response(w_payload, WEATHER_HOURLY_VARS, mode="hourly"))
        aq_df, aq_dups = deduplicate_hourly_frame(parse_open_meteo_response(aq_payload, AIR_QUALITY_HOURLY_VARS, mode="hourly"))
        self.assertEqual(w_dups, 0)
        self.assertEqual(aq_dups, 0)

        _, w_sum = validate_hourly_dataset(w_df, "weather_raw_hourly", WEATHER_HOURLY_VARS)
        _, aq_sum = validate_hourly_dataset(aq_df, "air_quality_raw_hourly", AIR_QUALITY_HOURLY_VARS)
        self.assertGreaterEqual(w_sum["completeness_pct"], 95.0)
        self.assertGreaterEqual(aq_sum["completeness_pct"], 95.0)

    def test_live_current_and_forecast_endpoints(self):
        w_curr, _ = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {"current": ",".join(WEATHER_CURRENT_VARS), "timezone": "Asia/Kolkata"},
            dataset_name="weather_live",
            mode="current",
        )
        aq_curr, _ = fetch_open_meteo_with_metrics(
            AIR_QUALITY_ENDPOINT,
            {"current": ",".join(AIR_QUALITY_CURRENT_VARS), "timezone": "Asia/Kolkata"},
            dataset_name="air_quality_live",
            mode="current",
        )
        w_df, _ = validate_and_clean_live_frame(parse_open_meteo_response(w_curr, WEATHER_CURRENT_VARS, mode="current"), WEATHER_CURRENT_VARS)
        aq_df, _ = validate_and_clean_live_frame(parse_open_meteo_response(aq_curr, AIR_QUALITY_CURRENT_VARS, mode="current"), AIR_QUALITY_CURRENT_VARS)
        synced = synchronize_live_readings(w_df, aq_df)
        self.assertEqual(len(synced), len(CITIES))

        f_payload, _ = fetch_open_meteo_with_metrics(
            WEATHER_ENDPOINT,
            {"daily": ",".join(FORECAST_DAILY_VARS), "forecast_days": 7, "timezone": "Asia/Kolkata"},
            dataset_name="weather_7d_forecast",
            mode="forecast",
        )
        f_df = parse_7d_weather_forecast(f_payload)
        self.assertEqual(len(f_df), 7 * len(CITIES))

    def test_live_weather_endpoint_rejects_excessive_past_days_with_reason(self):
        with self.assertRaisesRegex(ValueError, "Open-Meteo API error"):
            fetch_open_meteo_with_metrics(
                WEATHER_ENDPOINT,
                {
                    "hourly": "temperature_2m",
                    "past_days": OPEN_METEO_FORECAST_MAX_PAST_DAYS + 30,
                    "forecast_days": 1,
                    "timezone": "Asia/Kolkata",
                },
                dataset_name="limit_probe",
                mode="hourly",
            )


if __name__ == "__main__":
    unittest.main()
