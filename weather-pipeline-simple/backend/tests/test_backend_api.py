import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.config import Settings  # noqa: E402
from app.main import REQUIRED_ANALYTICAL_TABLES, create_app  # noqa: E402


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
            patch("app.main.get_existing_tables", return_value=set(REQUIRED_ANALYTICAL_TABLES)),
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
            self.assertTrue(payload["data_ready"])
            self.assertEqual(payload["missing_tables"], [])
            self.assertEqual(payload["database_role"], "read_only_analytics")
            self.assertTrue(payload["airflow_health"]["reachable"])
            serialized = str(payload).lower()
            self.assertNotIn("password", serialized)
            self.assertNotIn("fernet", serialized)

    def test_fresh_database_health_succeeds_while_readiness_returns_503_until_populated(self):
        # 1. Fresh DB: connectivity works (SELECT 1), but NO analytical tables exist yet.
        with (
            patch("app.main.get_existing_tables", return_value=set()),
            patch("app.main.query_one") as mock_one,
            patch("app.main.httpx.Client", side_effect=RuntimeError("offline")),
        ):
            mock_one.side_effect = [
                {"ok": 1},
                {"batch_latest_date": None, "live_latest_observed_at": None, "dq_latest_date": None, "cities_count": 0},
            ]
            health_resp = self.client.get("/api/v1/health")
            self.assertEqual(health_resp.status_code, 200)
            hp = health_resp.json()
            self.assertEqual(hp["status"], "ok")
            self.assertTrue(hp["database_connected"])
            self.assertFalse(hp["data_ready"])
            self.assertEqual(hp["missing_tables"], list(REQUIRED_ANALYTICAL_TABLES))

        # Readiness endpoint on fresh DB returns HTTP 503 with missing_tables list
        with (
            patch("app.main.get_existing_tables", return_value={"weather_features_final"}),
            patch("app.main.query_one", side_effect=[{"ok": 1}, {"cnt": 0}]),
        ):
            ready_resp = self.client.get("/api/v1/readiness")
            self.assertEqual(ready_resp.status_code, 503)
            rp = ready_resp.json()
            self.assertFalse(rp["ready"])
            self.assertTrue(rp["database_connected"])
            self.assertIn("weather_dashboard_latest", rp["missing_tables"])
            self.assertIn("weather_features_final", rp["empty_tables"])

        # 2. After Airflow DAGs execute and populate all required tables -> readiness returns HTTP 200
        with (
            patch("app.main.get_existing_tables", return_value=set(REQUIRED_ANALYTICAL_TABLES)),
            patch("app.main.query_one", return_value={"cnt": 8}),
        ):
            ready_ok = self.client.get("/api/v1/readiness")
            self.assertEqual(ready_ok.status_code, 200)
            rp_ok = ready_ok.json()
            self.assertTrue(rp_ok["ready"])
            self.assertEqual(rp_ok["missing_tables"], [])
            self.assertEqual(rp_ok["empty_tables"], [])

        # 3. Genuine Postgres outage -> BOTH /health and /readiness return sanitised HTTP 503 without leaking secrets
        with (
            patch.dict(
                os.environ,
                {
                    "METABASE_ANALYTICS_USER": "metabase_ro",
                    "METABASE_ANALYTICS_PASSWORD": "SuperSecretPassword_123!",
                },
                clear=False,
            ),
        ):
            from app.config import get_settings

            get_settings.cache_clear()
            try:
                app_with_secret = create_app()
                client_with_secret = TestClient(app_with_secret)
                err_msg = "connection to server at 'postgres' failed: postgresql://metabase_ro:SuperSecretPassword_123!@postgres:5432/weather_pipeline_db connection refused"
                with patch("app.main.query_one", side_effect=RuntimeError(err_msg)):
                    down_health = client_with_secret.get("/api/v1/health")
                    self.assertEqual(down_health.status_code, 503)
                    hp_err = down_health.json()
                    self.assertEqual(hp_err["status"], "unhealthy")
                    self.assertFalse(hp_err["database_connected"])
                    self.assertEqual(hp_err["error_code"], "DB_UNREACHABLE")
                    self.assertNotIn("SuperSecretPassword_123!", down_health.text)

                    down_ready = client_with_secret.get("/api/v1/readiness")
                    self.assertEqual(down_ready.status_code, 503)
                    self.assertFalse(down_ready.json()["database_connected"])
                    self.assertNotIn("SuperSecretPassword_123!", down_ready.text)
            finally:
                get_settings.cache_clear()

    def test_environment_variable_mappings_and_fallbacks(self):
        # Primary canonical names (matching Compose + .env.example)
        with patch.dict(
            os.environ,
            {
                "METABASE_ANALYTICS_USER": "canon_ro",
                "METABASE_ANALYTICS_PASSWORD": "canon_secret_pw",
                "BACKEND_CORS_ORIGINS": "http://127.0.0.1:3001, http://localhost:3001",
                "POSTGRES_READONLY_USER": "legacy_ro",
                "POSTGRES_READONLY_PASSWORD": "legacy_pw",
                "CORS_ORIGINS": "http://legacy:3000",
            },
            clear=False,
        ):
            s = Settings()
            self.assertEqual(s.ro_user, "canon_ro")
            self.assertEqual(s.ro_password, "canon_secret_pw")
            self.assertEqual(s.cors_origins, ["http://127.0.0.1:3001", "http://localhost:3001"])

        # Fallback compatibility when legacy POSTGRES_READONLY_* / CORS_ORIGINS are supplied
        clean_env = {
            k: v
            for k, v in os.environ.items()
            if k not in ("METABASE_ANALYTICS_USER", "METABASE_ANALYTICS_PASSWORD", "BACKEND_CORS_ORIGINS")
        }
        clean_env.update(
            {
                "POSTGRES_READONLY_USER": "ro_fallback",
                "POSTGRES_READONLY_PASSWORD": "fallback_secret_pw",
                "CORS_ORIGINS": "http://127.0.0.1:3001",
            }
        )
        with patch.dict(os.environ, clean_env, clear=True):
            s2 = Settings()
            self.assertEqual(s2.ro_user, "ro_fallback")
            self.assertEqual(s2.ro_password, "fallback_secret_pw")
            self.assertEqual(s2.cors_origins, ["http://127.0.0.1:3001"])

    def test_docker_compose_and_config_env_vars_are_standardised(self):
        compose_path = BACKEND_DIR.parent / "docker-compose.yml"
        compose_text = compose_path.read_text(encoding="utf-8")
        self.assertIn("METABASE_ANALYTICS_USER:", compose_text)
        self.assertIn("METABASE_ANALYTICS_PASSWORD:", compose_text)
        self.assertIn("BACKEND_CORS_ORIGINS:", compose_text)
        self.assertNotIn("POSTGRES_READONLY_USER:", compose_text)
        self.assertNotIn("POSTGRES_READONLY_PASSWORD:", compose_text)
        self.assertNotIn("\n      CORS_ORIGINS:", compose_text)

    def test_fresh_database_endpoints_gracefully_return_empty_200_and_do_not_cache_unready(self):
        with (
            patch("app.main.get_existing_tables", return_value=set()),
            patch("app.main.table_exists", return_value=False),
            patch("app.main.query_all", return_value=[]),
            patch("app.main.query_one", return_value={"total": 0}),
            patch("app.main.httpx.Client", side_effect=RuntimeError("offline")),
        ):
            for route in (
                "/api/v1/overview",
                "/api/v1/weather/live",
                "/api/v1/air-quality",
                "/api/v1/cities",
                "/api/v1/compare",
                "/api/v1/history",
                "/api/v1/risk",
                "/api/v1/forecasts",
                "/api/v1/quality",
                "/api/v1/pipeline",
            ):
                resp = self.client.get(route)
                self.assertEqual(resp.status_code, 200, f"Route {route} failed on empty DB")

        # Verify empty overview response was NOT stuck in TTL cache once tables arrive
        with (
            patch("app.main.get_existing_tables", return_value={"weather_dashboard_latest"}),
            patch("app.main.query_all", side_effect=[[{"city": "Delhi", "risk_score": 3}], [], [], [{"risk_category": "Moderate", "city_count": 1}]]),
            patch("app.main.query_one", return_value={"total_cities": 1, "avg_max_daily_aqi": 120.0}),
        ):
            populated = self.client.get("/api/v1/overview")
            self.assertEqual(populated.status_code, 200)
            self.assertTrue(populated.json()["data_ready"])
            self.assertEqual(len(populated.json()["cities"]), 1)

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
        all_tables = {"weather_dashboard_latest", "weather_live_readings", "pipeline_kpi_metrics", "weather_dashboard_top_risk_cities"}
        with (
            patch("app.main.get_existing_tables", return_value=all_tables),
            patch("app.main.query_all") as mock_all,
            patch("app.main.query_one") as mock_one,
        ):
            mock_all.side_effect = [sample_cities, sample_kpis, sample_cities[:1], [{"risk_category": "High", "city_count": 1}]]
            mock_one.return_value = {"total_cities": 2, "avg_max_daily_aqi": 150.0}
            ov = self.client.get("/api/v1/overview")
            self.assertEqual(ov.status_code, 200)
            self.assertEqual(len(ov.json()["cities"]), 2)
            self.assertIsNone(ov.json()["kpis"][0]["actual_value"])
            self.assertEqual(ov.json()["kpis"][0]["kpi_status"], "NO_DATA")

        with (
            patch("app.main.table_exists", return_value=True),
            patch("app.main.query_all", return_value=[{"city": "Delhi"}]),
        ):
            self.assertEqual(self.client.get("/api/v1/cities/NonExistentCity").status_code, 404)
            self.assertEqual(self.client.get("/api/v1/history?start_date=bad-date").status_code, 400)
            self.assertEqual(self.client.get("/api/v1/compare?cities=InvalidOnly").status_code, 400)

    def test_frontend_security_and_runtime_hardening(self):
        project_root = BACKEND_DIR.parent
        frontend_dir = project_root / "frontend"

        pkg = (frontend_dir / "package.json").read_text(encoding="utf-8")
        self.assertIn('"node": ">=24 <25"', pkg)
        self.assertIn('"eslint .",', pkg)
        self.assertIn('"next typegen && tsc --noEmit"', pkg)

        dockerfile_text = (frontend_dir / "Dockerfile").read_text(encoding="utf-8")
        self.assertEqual(dockerfile_text.count("FROM node:24-alpine"), 3)
        self.assertNotIn("node:20-alpine", dockerfile_text)

        proxy_text = (frontend_dir / "src" / "app" / "api" / "v1" / "[...path]" / "route.ts").read_text(
            encoding="utf-8"
        )
        self.assertIn("params: Promise<{ path: string[] }>", proxy_text)
        self.assertIn("await context.params", proxy_text)
        self.assertIn("ALLOWED_API_ROOTS", proxy_text)
        self.assertIn('"metabase"', proxy_text)
        self.assertIn("AbortSignal.timeout(15000)", proxy_text)
        self.assertIn('redirect: "error"', proxy_text)

        metabase_page_text = (frontend_dir / "src" / "app" / "metabase" / "page.tsx").read_text(encoding="utf-8")
        self.assertIn("/api/v1/metabase/status", metabase_page_text)
        self.assertIn("Open Environmental Intelligence Dashboard", metabase_page_text)
        self.assertIn("Open Metabase Administration", metabase_page_text)
        self.assertIn("metabase-embed-fallback", metabase_page_text)

    def test_metabase_url_validation_and_dynamic_discovery_states(self):
        import json
        import tempfile
        from app.config import get_settings, validate_http_url
        from app.metabase_service import build_metabase_dashboard_url, get_metabase_status, _clear_session_token

        self.assertEqual(
            build_metabase_dashboard_url("http://127.0.0.1:3000/", 7, 300),
            "http://127.0.0.1:3000/dashboard/7#refresh=300",
        )
        with self.assertRaises(ValueError):
            build_metabase_dashboard_url("javascript:alert(1)", 2, 300)
        with self.assertRaises(ValueError):
            build_metabase_dashboard_url("http://127.0.0.1:3000", 0, 300)
        with self.assertRaises(ValueError):
            build_metabase_dashboard_url("http://127.0.0.1:3000", 2, 0)
        with self.assertRaises(ValueError):
            validate_http_url("file:///etc/passwd")

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_file = Path(tmpdir) / "dashboard_metadata.json"
            meta_file.write_text(
                json.dumps({"dashboard_id": 2, "dashboard_name": "India Environmental Intelligence Dashboard"}),
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                {
                    "METABASE_INTERNAL_URL": "http://metabase:3000",
                    "METABASE_PUBLIC_URL": "http://127.0.0.1:3000",
                    "METABASE_EMAIL": "admin@example.com",
                    "METABASE_PASSWORD": "SecretMbPassword!99",
                    "METABASE_METADATA_FILE": str(meta_file),
                },
                clear=False,
            ):
                get_settings.cache_clear()
                _clear_session_token()
                try:
                    test_client = TestClient(create_app())
                    # 1. Dynamic ID 7 discovered + stale metadata (ID 2) flagged + duplicate dashboard detected
                    def make_resp(code, body=None, headers=None):
                        r = unittest.mock.MagicMock()
                        r.status_code = code
                        r.content = b"ok" if body is not None else b""
                        r.json.return_value = body
                        r.headers = headers or {}
                        r.raise_for_status = unittest.mock.MagicMock()
                        return r

                    all_tables = {
                        "weather_features_final",
                        "weather_dashboard_latest",
                        "city_risk_scores",
                        "weather_7d_forecast",
                        "city_pm25_forecasts",
                        "city_environmental_anomalies",
                    }
                    valid_params = [
                        {"id": "city-param"},
                        {"id": "date-param"},
                        {"id": "risk-cat-param"},
                        {"id": "aqi-cat-param"},
                    ]
                    valid_dashcards = [
                        {
                            "id": i,
                            "parameter_mappings": [{"parameter_id": fid} for fid in ("city-param", "date-param", "risk-cat-param", "aqi-cat-param")],
                        }
                        for i in range(27)
                    ]
                    with (
                        patch("app.metabase_service.get_existing_tables", return_value=all_tables),
                        patch("app.metabase_service.query_one", return_value={"cnt": 8}),
                        patch("app.metabase_service.httpx.Client") as mock_http,
                    ):
                        client = mock_http.return_value.__enter__.return_value
                        client.post.return_value = make_resp(200, {"id": "mb-session-secret-tok"})
                        client.get.side_effect = [
                            make_resp(200, {"status": "ok"}),
                            make_resp(200, {"has-user-setup": True, "enable-embedding": False}, {"x-frame-options": "DENY"}),
                            make_resp(
                                200,
                                [
                                    {"id": 1, "name": "Unrelated"},
                                    {"id": 5, "name": "India Environmental Intelligence Dashboard"},
                                    {"id": 7, "name": "India Environmental Intelligence Dashboard"},
                                ],
                            ),
                            make_resp(200, {"id": 7, "dashcards": valid_dashcards, "parameters": valid_params, "enable_embedding": False}),
                            make_resp(200, {"data": [{"id": 2, "name": "Weather Pipeline DB", "details": {"user": "metabase_ro"}}]}),
                        ]
                        res = test_client.get("/api/v1/metabase/status?refresh=true")
                        self.assertEqual(res.status_code, 200)
                        body = res.json()
                        self.assertEqual(body["dashboard_status"], "ready")
                        self.assertEqual(body["dashboard_id"], 7)
                        self.assertEqual(body["dashboard_url"], "http://127.0.0.1:3000/dashboard/7#refresh=300")
                        self.assertEqual(body["total_cards"], 27)
                        self.assertEqual(body["total_filters"], 4)
                        self.assertTrue(body["stale_metadata_detected"])
                        self.assertEqual(body["duplicate_dashboards_detected"], 1)
                        self.assertFalse(body["embedding_available"])
                        self.assertNotIn("SecretMbPassword!99", res.text)
                        self.assertNotIn("mb-session-secret-tok", res.text)
                        self.assertNotIn("http://metabase:3000", res.text)

                    # 2. Offline Metabase -> status offline, backend /health still 200
                    with patch("app.metabase_service.httpx.Client") as mock_http:
                        import httpx as real_httpx
                        mock_http.return_value.__enter__.return_value.get.side_effect = real_httpx.ConnectError("down")
                        off = get_metabase_status(get_settings())
                        self.assertEqual(off["service_status"], "offline")
                        self.assertEqual(off["dashboard_status"], "offline")
                        self.assertIsNone(off["dashboard_url"])

                    # 3. Deleted dashboard with stale metadata -> provisioning_required
                    _clear_session_token()
                    with (
                        patch("app.metabase_service.get_existing_tables", return_value={"weather_features_final", "weather_dashboard_latest", "city_risk_scores"}),
                        patch("app.metabase_service.query_one", return_value={"cnt": 8}),
                        patch("app.metabase_service.httpx.Client") as mock_http,
                    ):
                        client = mock_http.return_value.__enter__.return_value
                        client.post.return_value = make_resp(200, {"id": "tok2"})
                        client.get.side_effect = [
                            make_resp(200, {"status": "ok"}),
                            make_resp(200, {"has-user-setup": True}),
                            make_resp(200, [{"id": 1, "name": "Other"}]),
                        ]
                        prov = get_metabase_status(get_settings())
                        self.assertEqual(prov["dashboard_status"], "provisioning_required")
                        self.assertTrue(prov["stale_metadata_detected"])
                        self.assertIsNone(prov["dashboard_url"])

                    # 4. Partially provisioned dashboard (5 cards, missing filters) -> degraded
                    _clear_session_token()
                    with (
                        patch("app.metabase_service.get_existing_tables", return_value=all_tables),
                        patch("app.metabase_service.query_one", return_value={"cnt": 8}),
                        patch("app.metabase_service.httpx.Client") as mock_http,
                    ):
                        client = mock_http.return_value.__enter__.return_value
                        client.post.return_value = make_resp(200, {"id": "tok3"})
                        client.get.side_effect = [
                            make_resp(200, {"status": "ok"}),
                            make_resp(200, {"has-user-setup": True}),
                            make_resp(200, [{"id": 2, "name": "India Environmental Intelligence Dashboard"}]),
                            make_resp(200, {"id": 2, "dashcards": [{"id": i, "parameter_mappings": []} for i in range(5)], "parameters": [{"id": "city-param"}, {"id": "date-param"}]}),
                            make_resp(200, {"data": [{"id": 2, "name": "Weather Pipeline DB", "details": {"user": "metabase_ro"}}]}),
                        ]
                        deg = get_metabase_status(get_settings())
                        self.assertEqual(deg["dashboard_status"], "degraded")
                        self.assertEqual(deg["missing_cards"], 22)
                        self.assertEqual(deg["missing_filters"], 2)
                        self.assertEqual(deg["missing_filter_mappings"], ["city-param", "date-param", "risk-cat-param", "aqi-cat-param"])

                    # 5. Core 24 cards ready when optional tables are not populated + stale verification timestamp
                    _clear_session_token()
                    core_only_tables = {"weather_features_final", "weather_dashboard_latest", "city_risk_scores"}
                    meta_file.write_text(
                        json.dumps({
                            "dashboard_id": 2,
                            "dashboard_name": "India Environmental Intelligence Dashboard",
                            "updated_at": "2020-01-01T00:00:00+00:00",
                        }),
                        encoding="utf-8",
                    )
                    with (
                        patch("app.metabase_service.get_existing_tables", return_value=core_only_tables),
                        patch("app.metabase_service.query_one", return_value={"cnt": 8}),
                        patch("app.metabase_service.httpx.Client") as mock_http,
                    ):
                        client = mock_http.return_value.__enter__.return_value
                        client.post.return_value = make_resp(200, {"id": "tok4"})
                        client.get.side_effect = [
                            make_resp(200, {"status": "ok"}),
                            make_resp(200, {"has-user-setup": True}),
                            make_resp(200, [{"id": 2, "name": "India Environmental Intelligence Dashboard"}]),
                            make_resp(200, {"id": 2, "dashcards": valid_dashcards[:24], "parameters": valid_params}),
                            make_resp(200, {"data": [{"id": 2, "name": "Weather Pipeline DB", "details": {"user": "metabase_ro"}}]}),
                        ]
                        core_ok = get_metabase_status(get_settings())
                        self.assertEqual(core_ok["dashboard_status"], "ready")
                        self.assertFalse(core_ok["optional_analytics_available"])
                        self.assertEqual(core_ok["expected_cards"], 24)
                        self.assertFalse(core_ok["query_verified"])

                    # 6. Duplicate dashboard selection parity
                    from app.metabase_service import select_dashboard
                    dash_pool = [
                        {"id": True, "name": "India Environmental Intelligence Dashboard"},
                        {"id": 0, "name": "India Environmental Intelligence Dashboard"},
                        {"id": 3, "name": "India Environmental Intelligence Dashboard", "archived": True},
                        {"id": 4, "name": "India Environmental Intelligence Dashboard"},
                        {"id": 9, "name": "India Environmental Intelligence Dashboard"},
                        {"id": 12, "name": "Other Dashboard"},
                    ]
                    sel_pref, cnt = select_dashboard(dash_pool, "India Environmental Intelligence Dashboard", preferred_id=4)
                    self.assertEqual(cnt, 2)
                    self.assertEqual(sel_pref["id"], 4)
                    sel_fallback, _ = select_dashboard(dash_pool, "India Environmental Intelligence Dashboard", preferred_id=99)
                    self.assertEqual(sel_fallback["id"], 9)
                finally:
                    get_settings.cache_clear()
                    _clear_session_token()


if __name__ == "__main__":
    unittest.main()
