from datetime import date, datetime, timedelta
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_DIR / "dags"
METABASE_DIR = PROJECT_DIR / "metabase"
for path_dir in (DAGS_DIR, METABASE_DIR):
    if str(path_dir) not in sys.path:
        sys.path.insert(0, str(path_dir))

from pipeline_utils import (  # noqa: E402
    AIR_QUALITY_HOURLY_VARS,
    CITIES,
    DEFAULT_SCORING_CONFIG,
    FEATURE_COLUMNS,
    IST,
    WEATHER_ENDPOINT,
    WEATHER_HOURLY_VARS,
    build_daily_features,
    build_feature_create_sql,
    classify_aqi_category,
    dataframe_records,
    fetch_open_meteo_json,
    parse_open_meteo_response,
    score_city_snapshot,
)
from setup_metabase import build_field_filter_tag  # noqa: E402


class PipelineUtilsTests(unittest.TestCase):
    def test_cities_match_plan(self):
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
                    "pm2_5": [5.0, 6.0],
                    "nitrogen_dioxide": [12.0, 13.0],
                    "ozone": [30.0, 31.0],
                    "us_aqi": [50.0, 55.0],
                }
            }
            for _ in range(8)
        ]
        with self.assertRaisesRegex(ValueError, "Length mismatch"):
            parse_open_meteo_response(mismatch_payload, AIR_QUALITY_HOURLY_VARS, mode="hourly", now_ist=now_ist)

    def test_aqi_category_boundaries(self):
        cases = [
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
        for value, expected in cases:
            self.assertEqual(classify_aqi_category(value), expected, f"Failed for AQI={value}")
        self.assertIsNone(classify_aqi_category(np.nan))

    def test_daily_aggregation_and_feature_thresholds(self):
        today_ist = date(2026, 12, 16)
        weather_rows = []
        aq_rows = []
        for day_offset in range(16):
            day = date(2026, 12, 1) + timedelta(days=day_offset)
            for hour in (6, 14):
                ts = datetime(day.year, day.month, day.day, hour, 0, tzinfo=IST)
                is_last_complete = day_offset == 14
                weather_rows.append(
                    {
                        "observed_at": ts,
                        "city": "Delhi",
                        "temperature_2m": 30.0,
                        "relative_humidity_2m": 80.0 if is_last_complete else 50.0,
                        "apparent_temperature": 40.0 if is_last_complete else 35.0,
                        "precipitation": 10.0 if is_last_complete else 0.0,
                        "wind_speed_10m": 12.0,
                    }
                )
                aq_rows.append(
                    {
                        "observed_at": ts,
                        "city": "Delhi",
                        "pm10": 80.0,
                        "pm2_5": 60.0 if day_offset >= 8 else 40.0,
                        "nitrogen_dioxide": 25.0,
                        "ozone": 45.0,
                        "us_aqi": 155.0,
                    }
                )

        features = build_daily_features(
            pd.DataFrame(weather_rows),
            pd.DataFrame(aq_rows),
            today_ist=today_ist,
        )
        self.assertEqual(list(features.columns), list(FEATURE_COLUMNS))
        self.assertNotIn(today_ist, set(features["date"]))
        self.assertEqual(len(features), 15)

        latest = features.sort_values("date").iloc[-1]
        self.assertEqual(latest["heat_level"], 2)
        self.assertEqual(latest["rain_flag"], 1)
        self.assertEqual(latest["humid_flag"], 1)
        self.assertEqual(latest["pm25_rising_flag"], 1)
        self.assertEqual(latest["aqi_category"], "Unhealthy")

        day_one = features.sort_values("date").iloc[0]
        self.assertEqual(day_one["heat_level"], 1)
        self.assertEqual(day_one["rain_flag"], 0)
        self.assertEqual(day_one["humid_flag"], 0)

    def test_scoring_min_max_and_missing_values(self):
        df = pd.DataFrame(
            [
                {
                    "date": date(2026, 12, 9),
                    "city": "MaxRisk",
                    "aqi_max": 250.0,
                    "pm25_mean": 120.0,
                    "apparent_temp_max": 42.0,
                    "rain_sum_mm": 25.0,
                    "pm25_rising_flag": 1,
                    "heat_level": 2,
                    "rain_flag": 1,
                    "humid_flag": 1,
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
                },
                {
                    "date": date(2026, 12, 9),
                    "city": "MissingData",
                    "aqi_max": np.nan,
                    "pm25_mean": np.nan,
                    "apparent_temp_max": np.nan,
                    "rain_sum_mm": np.nan,
                    "pm25_rising_flag": np.nan,
                    "heat_level": np.nan,
                    "rain_flag": np.nan,
                    "humid_flag": np.nan,
                },
            ]
        )
        scores = score_city_snapshot(df, DEFAULT_SCORING_CONFIG).set_index("city")
        self.assertEqual(scores.loc["MaxRisk", "risk_score"], 9)
        self.assertEqual(scores.loc["MinRisk", "risk_score"], 0)
        self.assertEqual(scores.loc["MissingData", "risk_score"], 0)
        self.assertEqual(scores.loc["MissingData", "aqi_points"], 0)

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

    def test_fetch_open_meteo_json_preserves_http_400_reason(self):
        mock_response = MagicMock()
        mock_response.status_code = 400
        mock_response.json.return_value = {
            "error": True,
            "reason": "Parameter 'hourly' contains unknown variable",
        }
        mock_session = MagicMock()
        mock_session.__enter__.return_value = mock_session
        mock_session.get.return_value = mock_response

        with patch("pipeline_utils._http_session", return_value=mock_session):
            with self.assertRaisesRegex(
                ValueError, "Parameter 'hourly' contains unknown variable"
            ):
                fetch_open_meteo_json(WEATHER_ENDPOINT, {"hourly": "invalid_var"})

    def test_build_field_filter_tag_structure(self):
        city_tag = build_field_filter_tag("city-aqi", "city", "City", 42, "string/=")
        self.assertEqual(city_tag["type"], "dimension")
        self.assertEqual(city_tag["widget-type"], "string/=")
        self.assertEqual(city_tag["dimension"], ["field", 42, None])

        date_tag = build_field_filter_tag("date-aqi", "date_range", "Date range", 99, "date/all-options")
        self.assertEqual(date_tag["type"], "dimension")
        self.assertEqual(date_tag["widget-type"], "date/all-options")
        self.assertEqual(date_tag["dimension"], ["field", 99, None])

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


class DagStructureTests(unittest.TestCase):
    def test_airflow_dags_match_plan(self):
        os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
        self.assertEqual(dagbag.import_errors, {})

        expected_schedules = {
            "weather_master_pipeline_dag": "30 0 * * *",
            "weather_ingestion_dag": None,
            "weather_features_dag": None,
            "weather_scoring_dag": None,
            "weather_live_dag": "*/15 * * * *",
        }
        expected_edges = {
            "weather_master_pipeline_dag": [
                ("trigger_ingestion", "trigger_features"),
                ("trigger_features", "trigger_scoring"),
            ],
            "weather_ingestion_dag": [
                ("fetch_weather_hourly", "load_to_postgres"),
                ("fetch_air_quality_hourly", "load_to_postgres"),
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
                ("append_score_history", "load_and_export"),
            ],
            "weather_live_dag": [
                ("fetch_live_readings", "append_to_postgres"),
                ("append_to_postgres", "export_live_csv"),
            ],
        }
        self.assertEqual(set(dagbag.dags.keys()), set(expected_edges.keys()))

        for dag_id, edges in expected_edges.items():
            dag = dagbag.dags[dag_id]
            self.assertEqual(dag.schedule_interval, expected_schedules[dag_id])
            for upstream, downstream in edges:
                self.assertIn(downstream, dag.get_task(upstream).downstream_task_ids)

        master_dag = dagbag.dags["weather_master_pipeline_dag"]
        for task in master_dag.tasks:
            self.assertIsNotNone(task.execution_timeout)


if __name__ == "__main__":
    unittest.main()
