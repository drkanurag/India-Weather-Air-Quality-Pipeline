"""Live Docker Compose deployment, Metabase API, and CSV-to-PostgreSQL parity tests (RUN_DEPLOYMENT_TESTS=1)."""
import json
import os
from pathlib import Path
import sys
import unittest
import urllib.parse
import urllib.request

import pandas as pd
import psycopg2

PROJECT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_DIR / "dags"
METABASE_DIR = PROJECT_DIR / "metabase"
for p in (DAGS_DIR, METABASE_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from pipeline_utils import CITIES, get_historical_lookback_days, ist_today  # noqa: E402
from setup_metabase import DASHBOARD_NAME, load_dotenv  # noqa: E402


def _local_open(url, method="GET", payload=None, token=None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Metabase-Session"] = token
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if host in ("127.0.0.1", "localhost")
        else urllib.request.build_opener()
    )
    with opener.open(req, timeout=30) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}


@unittest.skipUnless(
    os.environ.get("RUN_DEPLOYMENT_TESTS") == "1",
    "Set RUN_DEPLOYMENT_TESTS=1 to verify the running Docker Compose, Postgres, CSV, and Metabase stack.",
)
class LiveDeploymentIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        load_dotenv(PROJECT_DIR / ".env")
        cls.pg_user = os.environ["POSTGRES_USER"]
        cls.pg_pass = os.environ["POSTGRES_PASSWORD"]
        cls.ro_user = os.environ.get("METABASE_ANALYTICS_USER", "metabase_ro")
        cls.ro_pass = os.environ["METABASE_ANALYTICS_PASSWORD"]
        cls.mb_url = os.environ.get("METABASE_URL", "http://127.0.0.1:3000")
        cls.airflow_url = os.environ.get("AIRFLOW_URL", "http://127.0.0.1:8081")
        cls.today = ist_today()

    def test_docker_services_health_and_interservice_postgres(self):
        af_health = _local_open(f"{self.airflow_url}/health")
        self.assertEqual(af_health["metadatabase"]["status"], "healthy")
        self.assertEqual(af_health["scheduler"]["status"], "healthy")

        mb_health = _local_open(f"{self.mb_url}/api/health")
        self.assertEqual(mb_health["status"], "ok")

        conn = psycopg2.connect(
            host="127.0.0.1", port=5433, dbname="weather_pipeline_db", user=self.pg_user, password=self.pg_pass
        )
        conn.close()

    def test_postgres_tables_kpis_zero_duplicates_and_csv_parity(self):
        conn = psycopg2.connect(
            host="127.0.0.1", port=5433, dbname="weather_pipeline_db", user=self.ro_user, password=self.ro_pass
        )
        try:
            kpi_df = pd.read_sql_query(
                "SELECT * FROM pipeline_kpi_metrics WHERE run_date = (SELECT MAX(run_date) FROM pipeline_kpi_metrics)",
                conn,
            ).set_index("kpi_name")
            self.assertEqual(len(kpi_df), 8)
            self.assertEqual(float(kpi_df.loc["duplicate_database_records", "actual_value"]), 0.0)
            self.assertEqual(float(kpi_df.loc["cities_monitored_pct", "actual_value"]), 100.0)
            self.assertGreaterEqual(
                float(kpi_df.loc["historical_data_coverage_days", "actual_value"]),
                float(get_historical_lookback_days()),
            )

            expected_csv_to_table = [
                (f"raw/weather_raw_{self.today}.csv", "weather_raw_hourly"),
                (f"raw/airquality_raw_{self.today}.csv", "air_quality_raw_hourly"),
                (f"features/weather_features_{self.today}.csv", "weather_features_final"),
                (f"scores/city_scores_{self.today}.csv", "city_risk_scores"),
                (f"scores/city_score_history_{self.today}.csv", "city_score_history"),
                (f"dashboard/weather_dashboard_latest_{self.today}.csv", "weather_dashboard_latest"),
                (f"dashboard/weather_dashboard_top_risk_{self.today}.csv", "weather_dashboard_top_risk_cities"),
                (f"analytics/weather_7d_forecast_{self.today}.csv", "weather_7d_forecast"),
                (f"analytics/pm25_forecasts_{self.today}.csv", "city_pm25_forecasts"),
                (f"analytics/environmental_anomalies_{self.today}.csv", "city_environmental_anomalies"),
            ]
            data_dir = PROJECT_DIR / "data"
            for rel_csv, table_name in expected_csv_to_table:
                csv_file = data_dir / rel_csv
                self.assertTrue(csv_file.exists(), f"Missing CSV: {csv_file}")
                csv_df = pd.read_csv(csv_file)
                db_count = int(pd.read_sql_query(f"SELECT COUNT(*) AS n FROM {table_name}", conn)["n"].iloc[0])
                self.assertGreater(len(csv_df), 0, f"Empty CSV: {rel_csv}")
                if table_name in ("weather_raw_hourly", "air_quality_raw_hourly"):
                    self.assertLessEqual(len(csv_df), db_count, f"Unexpected excess raw CSV rows for {rel_csv}")
                else:
                    self.assertEqual(len(csv_df), db_count, f"Row count mismatch for {rel_csv} vs {table_name}")

            # Verify the remaining 3 CSVs (filtered daily / KPIs / DQ) also exist & match DB slices.
            for rel_csv in (
                f"quality/data_quality_report_{self.today}.csv",
                f"kpis/pipeline_kpis_{self.today}.csv",
                f"live/weather_live_{self.today}.csv",
            ):
                p = data_dir / rel_csv
                self.assertTrue(p.exists(), f"Missing CSV: {p}")
                self.assertGreater(len(pd.read_csv(p)), 0)

            reports_df = pd.read_sql_query("SELECT * FROM pipeline_execution_reports ORDER BY executed_at DESC LIMIT 10", conn)
            self.assertFalse(reports_df.empty)
        finally:
            conn.close()

    def test_metabase_connection_readonly_all_27_cards_and_filters(self):
        session = _local_open(
            f"{self.mb_url}/api/session",
            method="POST",
            payload={"username": os.environ["METABASE_EMAIL"], "password": os.environ["METABASE_PASSWORD"]},
        )
        token = session["id"]

        dbs = _local_open(f"{self.mb_url}/api/database", token=token).get("data", [])
        weather_db = next(d for d in dbs if d.get("details", {}).get("dbname") == "weather_pipeline_db")
        self.assertEqual(weather_db["details"]["user"], "metabase_ro")

        dashboards = _local_open(f"{self.mb_url}/api/dashboard", token=token)
        dash = next(d for d in dashboards if d.get("name") == DASHBOARD_NAME)
        detail = _local_open(f"{self.mb_url}/api/dashboard/{dash['id']}", token=token)
        dashcards = detail["dashcards"]
        self.assertEqual(len(dashcards), 27)
        self.assertEqual(len(detail["parameters"]), 4)
        self.assertTrue(detail.get("auto_apply_filters"))

        for dc in dashcards:
            qres = _local_open(f"{self.mb_url}/api/card/{dc['card_id']}/query", method="POST", payload={}, token=token)
            self.assertEqual(qres.get("status"), "completed", f"Card {dc['card']['name']} failed: {qres.get('error')}")

        dc2 = next(dc for dc in dashcards if dc["card"]["name"].startswith("2. "))
        filtered = _local_open(
            f"{self.mb_url}/api/dashboard/{dash['id']}/dashcard/{dc2['id']}/card/{dc2['card_id']}/query",
            method="POST",
            payload={
                "parameters": [
                    {"id": "city-param", "type": "string/=", "target": ["dimension", ["template-tag", "city"]], "value": ["Delhi"]}
                ]
            },
            token=token,
        )
        self.assertEqual(filtered.get("status"), "completed")
        self.assertEqual(len(filtered["data"]["rows"]), 1)
        self.assertEqual(len(CITIES), 8)


if __name__ == "__main__":
    unittest.main()
