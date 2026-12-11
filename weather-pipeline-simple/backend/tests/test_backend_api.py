from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.main import create_app  # noqa: E402


class BackendApiTests(unittest.TestCase):
    def setUp(self):
        self.app = create_app()
        self.client = TestClient(self.app)

    def test_health_and_no_credential_exposure(self):
        fake_resp = unittest.mock.MagicMock()
        fake_resp.status_code = 200
        fake_resp.json.return_value = {
            "metadatabase": {"status": "healthy"},
            "scheduler": {"status": "healthy"},
        }
        with (
            patch("app.main.query_one") as mock_one,
            patch("app.main.httpx.Client") as mock_http_cls,
        ):
            mock_http_cls.return_value.__enter__.return_value.get.return_value = fake_resp
            mock_one.side_effect = [
                {"ok": 1},
                {
                    "batch_latest_date": "2026-12-10",
                    "live_latest_observed_at": "2026-12-11T10:15:00+05:30",
                    "dq_latest_date": "2026-12-11",
                    "cities_count": 8,
                },
            ]
            resp = self.client.get("/api/v1/health")
            self.assertEqual(resp.status_code, 200)
            payload = resp.json()
            self.assertEqual(payload["status"], "ok")
            self.assertTrue(payload["database_connected"])
            self.assertEqual(payload["database_role"], "read_only_analytics")
            self.assertTrue(payload["airflow_health"]["reachable"])
            serialized = str(payload).lower()
            self.assertNotIn("password", serialized)
            self.assertNotIn("fernet", serialized)

    def test_overview_quality_history_validation_and_city_endpoints(self):
        sample_cities = [
            {"city": "Delhi", "risk_score": 4, "risk_category": "Moderate", "score_status": "OK"},
            {"city": "Mumbai", "risk_score": 5, "risk_category": "High", "score_status": "OK"},
        ]
        sample_kpis = [
            {
                "run_date": "2026-12-11",
                "kpi_name": "duplicate_database_records",
                "actual_value": None,
                "target_value": 0.0,
                "unit": "count",
                "source_table": "city_score_history",
                "formula": "Direct check",
                "kpi_status": "NO_DATA",
            }
        ]
        with (
            patch("app.main.query_all") as mock_all,
            patch("app.main.query_one") as mock_one,
            patch("app.main.table_exists", return_value=True),
        ):
            mock_all.side_effect = [sample_cities, sample_kpis, sample_cities[:1], [{"risk_category": "High", "city_count": 1}]]
            mock_one.return_value = {"total_cities": 2, "avg_max_daily_aqi": 150.0}
            ov = self.client.get("/api/v1/overview")
            self.assertEqual(ov.status_code, 200)
            self.assertEqual(len(ov.json()["cities"]), 2)
            self.assertIsNone(ov.json()["kpis"][0]["actual_value"])
            self.assertEqual(ov.json()["kpis"][0]["kpi_status"], "NO_DATA")

        with patch("app.main.query_all", return_value=[{"city": "Delhi"}]):
            self.assertEqual(self.client.get("/api/v1/cities/NonExistentCity").status_code, 404)
            self.assertEqual(self.client.get("/api/v1/history?start_date=bad-date").status_code, 400)
            self.assertEqual(self.client.get("/api/v1/compare?cities=InvalidOnly").status_code, 400)

    def test_forecasts_air_quality_risk_and_pipeline_endpoints(self):
        with (
            patch("app.main.table_exists", return_value=False),
            patch("app.main.query_all", return_value=[]),
            patch("app.main.httpx.Client", side_effect=RuntimeError("offline")),
        ):
            fc = self.client.get("/api/v1/forecasts")
            self.assertEqual(fc.status_code, 200)
            self.assertFalse(fc.json()["availability"]["city_pm25_forecasts"])

            pipe = self.client.get("/api/v1/pipeline")
            self.assertEqual(pipe.status_code, 200)
            data = pipe.json()
            self.assertEqual(len(data["dags"]), 7)
            self.assertEqual(len(data["csv_outputs"]), 13)
            self.assertEqual(data["metabase_summary"]["total_cards"], 27)
            self.assertFalse(data["airflow_health"]["reachable"])

        with (
            patch("app.main.query_all", return_value=[]),
            patch("app.main.query_one", return_value={"total": 0}),
        ):
            self.assertEqual(self.client.get("/api/v1/air-quality").status_code, 200)
            self.assertEqual(self.client.get("/api/v1/weather/live").status_code, 200)
            self.assertEqual(self.client.get("/api/v1/risk").status_code, 200)
            self.assertEqual(self.client.get("/api/v1/quality").status_code, 200)
            self.assertEqual(self.client.get("/api/v1/history").status_code, 200)


if __name__ == "__main__":
    unittest.main()
