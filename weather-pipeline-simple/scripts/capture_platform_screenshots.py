"""Automated browser verification & genuine screenshot generator.

Verifies:
1. Next.js Environmental Intelligence Platform desktop (1440x900) and mobile (390x844) routes,
   dark/light theme toggle, interactive navigation, API readiness, and zero runtime errors.
2. Apache Airflow UI DAG overview and weather_master_pipeline_dag Grid runs.
3. Metabase dashboard render, City filter persistence, and an observed five-minute auto-refresh.

Playwright is required for passing verification. The Chrome CDP fallback captures diagnostic
screenshots only and exits as unverified when mandatory checks cannot be performed.
"""
from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid
import urllib.parse
import urllib.request
from datetime import datetime, timezone


PROJECT_DIR = Path(__file__).resolve().parents[1]
RUN_ID = os.environ.get("GITHUB_RUN_ID")
RUN_ATTEMPT = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
RUN_DIRECTORY = f"{RUN_ID}-{RUN_ATTEMPT}" if RUN_ID else f"local-{uuid.uuid4().hex}"
METABASE_REFRESH_INTERVAL_SECONDS = 300
METABASE_REFRESH_TOLERANCE_SECONDS = 15
METABASE_INITIAL_QUERY_TIMEOUT_SECONDS = 120
METABASE_REFRESH_COMPLETION_GRACE_SECONDS = 60
METABASE_ASSET_ERROR_HANDLER = "Metabase.AssetErrorLoad(this)"
METABASE_ASSET_CSP_EVENT_COUNT = 5
METABASE_ASSET_CSP_BLOCK_MESSAGE = (
    "Executing inline event handler violates the following Content Security Policy directive 'script-src"
)
METABASE_DASHCARD_QUERY_RE = re.compile(
    r"/api/dashboard/([^/]+)/dashcard/([^/]+)/card/([^/]+)/query$"
)
OUT_DIR = Path(
    os.environ.get(
        "PLATFORM_ARTIFACT_DIR",
        str(PROJECT_DIR / "artifacts" / "platform-verification" / RUN_DIRECTORY),
    )
).resolve()
REQUIRED_CHECKS = (
    "frontend_application_loaded",
    "essential_api_requests_succeeded",
    "theme_toggle_light_mode",
    "mobile_no_horizontal_overflow",
    "interactive_navigation",
    "frontend_metabase_hub_loaded",
    "frontend_metabase_status_verified",
    "frontend_metabase_dashboard_link_valid",
    "frontend_metabase_navigation_verified",
    "frontend_metabase_fallback_verified",
    "airflow_home_rendered",
    "airflow_master_grid_rendered",
    "metabase_dashboard_rendered",
    "metabase_assets_loaded",
    "metabase_city_filter_applied",
    "metabase_refresh_configured",
    "metabase_initial_queries_completed",
    "metabase_auto_refresh_verified",
    "metabase_refresh_timing_valid",
    "metabase_filter_preserved_after_refresh",
)
REQUIRED_SCREENSHOTS = (
    "web_home_desktop.png",
    "web_overview_desktop.png",
    "web_map_desktop.png",
    "web_air_quality_desktop.png",
    "web_risk_analysis_desktop.png",
    "web_forecasts_desktop.png",
    "web_pipeline_desktop.png",
    "web_overview_light_desktop.png",
    "web_home_mobile.png",
    "web_overview_mobile.png",
    "web_metabase_hub_desktop.png",
    "web_metabase_hub_mobile.png",
    "metabase_dashboard_opened_from_frontend.png",
    "airflow_dags_overview.png",
    "airflow_master_pipeline_grid.png",
    "metabase_dashboard_overview.png",
    "metabase_dashboard_after_auto_refresh.png",
)


def _load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def _http_json(url: str, headers: dict | None = None) -> dict:
    req = urllib.request.Request(url, headers=headers or {})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _get_metabase_session(mb_url: str, email: str, password: str) -> tuple[str | None, int | None]:
    req = urllib.request.Request(
        f"{mb_url}/api/session",
        data=json.dumps({"username": email, "password": password}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    token = json.loads(opener.open(req, timeout=20).read().decode("utf-8"))["id"]
    dreq = urllib.request.Request(
        f"{mb_url}/api/dashboard",
        headers={"X-Metabase-Session": token},
    )
    dashes = json.loads(opener.open(dreq, timeout=20).read().decode("utf-8"))
    dashboard = next(
        (item for item in dashes if item.get("name") == "India Environmental Intelligence Dashboard"),
        None,
    )
    return token, int(dashboard["id"]) if dashboard else None


def _get_metabase_dashboard_detail(mb_url: str, token: str, dashboard_id: int) -> dict:
    detail = _http_json(
        f"{mb_url}/api/dashboard/{dashboard_id}",
        headers={"X-Metabase-Session": token},
    )
    if not isinstance(detail, dict) or not isinstance(detail.get("dashcards"), list):
        raise ValueError(f"Metabase dashboard {dashboard_id} returned an invalid detail response")
    return detail


def _dashboard_query_identifiers(url: str) -> tuple[str | None, str | None, str | None]:
    path = urllib.parse.urlparse(url).path
    match = METABASE_DASHCARD_QUERY_RE.search(path)
    return (match.group(1), match.group(2), match.group(3)) if match else (None, None, None)


def _valid_metabase_query_payload(payload: object) -> tuple[bool, int | None, int | None]:
    if not isinstance(payload, dict) or payload.get("status") != "completed":
        return False, None, None
    data = payload.get("data")
    if not isinstance(data, dict):
        return False, None, None
    rows = data.get("rows")
    columns = data.get("cols")
    if not isinstance(rows, list) or not isinstance(columns, list):
        return False, None, None
    if any(not isinstance(row, list) or len(row) != len(columns) for row in rows):
        return False, None, None
    return True, len(rows), len(columns)


def evaluate_metabase_refresh(
    query_records: list[dict],
    expected_dashcard_ids: set[str],
    city_dashcard_ids: set[str],
    current_url: str,
    refresh_reference_monotonic: float | None,
    initial_baseline_monotonic: float | None,
    navigation_changed: bool,
) -> dict[str, bool]:
    lower_bound = (
        refresh_reference_monotonic
        + METABASE_REFRESH_INTERVAL_SECONDS
        - METABASE_REFRESH_TOLERANCE_SECONDS
        if refresh_reference_monotonic is not None
        else None
    )
    upper_bound = (
        refresh_reference_monotonic
        + METABASE_REFRESH_INTERVAL_SECONDS
        + METABASE_REFRESH_TOLERANCE_SECONDS
        if refresh_reference_monotonic is not None
        else None
    )
    initial_records = [record for record in query_records if record.get("phase") == "initial"]
    initial_successes = {
        record.get("dashcard_id")
        for record in initial_records
        if record.get("response_valid") is True
    }
    initial_queries_completed = (
        bool(expected_dashcard_ids)
        and expected_dashcard_ids.issubset(initial_successes)
        and all(
            record.get("response_completed_monotonic") is not None
            for record in initial_records
        )
        and not any(
            record.get("response_valid") is False
            for record in initial_records
            if record.get("dashcard_id") in expected_dashcard_ids
        )
    )

    refresh_records = [
        record
        for record in query_records
        if record.get("phase") == "refresh"
        and record.get("dashcard_id") in expected_dashcard_ids
        and lower_bound is not None
        and upper_bound is not None
        and isinstance(record.get("request_started_monotonic"), (int, float))
        and lower_bound <= record["request_started_monotonic"] <= upper_bound
    ]
    refresh_successes = {
        record.get("dashcard_id")
        for record in refresh_records
        if record.get("response_valid") is True
    }
    refresh_queries_completed = (
        bool(expected_dashcard_ids)
        and expected_dashcard_ids.issubset(refresh_successes)
        and all(
            record.get("response_completed_monotonic") is not None
            for record in refresh_records
        )
        and not any(record.get("response_valid") is False for record in refresh_records)
    )

    timing_valid = False
    baseline_before_refresh_window = (
        initial_baseline_monotonic is not None
        and lower_bound is not None
        and initial_baseline_monotonic < lower_bound
    )
    if lower_bound is not None and upper_bound is not None and refresh_records:
        request_times = [record["request_started_monotonic"] for record in refresh_records]
        timing_valid = (
            baseline_before_refresh_window
            and refresh_queries_completed
            and expected_dashcard_ids.issubset(refresh_successes)
            and all(lower_bound <= started <= upper_bound for started in request_times)
            and max(request_times) - min(request_times) <= METABASE_REFRESH_TOLERANCE_SECONDS
            and not navigation_changed
        )

    parsed_query = urllib.parse.parse_qs(urllib.parse.urlparse(current_url).query)
    delhi_filter_in_url = any(
        value.strip().lower() == "delhi"
        for value in parsed_query.get("city", [])
    )
    city_refresh_successes = {
        record.get("dashcard_id")
        for record in refresh_records
        if record.get("response_valid") is True and record.get("city_delhi") is True
    }
    filter_preserved = (
        bool(city_dashcard_ids)
        and delhi_filter_in_url
        and city_dashcard_ids.issubset(city_refresh_successes)
    )

    return {
        "metabase_initial_queries_completed": initial_queries_completed,
        "metabase_auto_refresh_verified": (
            initial_queries_completed
            and initial_baseline_monotonic is not None
            and baseline_before_refresh_window
            and refresh_queries_completed
            and timing_valid
            and not navigation_changed
        ),
        "metabase_refresh_timing_valid": timing_valid,
        "metabase_filter_preserved_after_refresh": filter_preserved,
    }


def validate_browser_results(results: dict) -> list[str]:
    checks = results.get("checks", {})
    failures = [
        f"mandatory browser check is missing or false: {name}"
        for name in REQUIRED_CHECKS
        if checks.get(name) is not True
    ]
    failures.extend(results.get("errors", []))

    screenshots = {Path(path).name: Path(path) for path in results.get("screenshots", [])}
    for filename in REQUIRED_SCREENSHOTS:
        path = screenshots.get(filename)
        if path is None or not path.is_file() or path.stat().st_size == 0:
            failures.append(f"required fresh screenshot is missing or empty: {filename}")
        elif not path.resolve().is_relative_to(OUT_DIR.resolve()):
            failures.append(f"required screenshot is outside this run's artifact directory: {filename}")
    return failures


def browser_verification_exit_code(results: dict) -> int:
    return 1 if validate_browser_results(results) else 0


def _is_metabase_asset_fallback_csp_event(
    events: list[str],
    inline_handlers: list[dict],
    asset_statuses: dict[str, int],
    mb_url: str,
) -> bool:
    if (
        len(events) != METABASE_ASSET_CSP_EVENT_COUNT
        or len(inline_handlers) != METABASE_ASSET_CSP_EVENT_COUNT
    ):
        return False

    # Metabase v0.50.32 emits these CSP-blocked fallbacks even when its bundles load successfully.
    metabase_host = urllib.parse.urlparse(mb_url).netloc
    script_urls = set()
    for handler in inline_handlers:
        source = urllib.parse.urlparse(handler.get("src", ""))
        if (
            handler.get("tag") != "SCRIPT"
            or handler.get("attribute") != "onerror"
            or handler.get("value") != METABASE_ASSET_ERROR_HANDLER
            or source.netloc != metabase_host
            or not source.path.startswith("/app/dist/")
        ):
            return False
        script_urls.add(handler["src"])

    return (
        len(script_urls) == METABASE_ASSET_CSP_EVENT_COUNT
        and all(200 <= asset_statuses.get(url, 0) < 300 for url in script_urls)
        and all(
            METABASE_ASSET_CSP_BLOCK_MESSAGE in event
            and "action has been blocked." in event
            for event in events
        )
    )


def _track_browser_errors(page, label: str, results: dict) -> None:
    page.on("pageerror", lambda exc: results["errors"].append(f"{label} pageerror: {exc}"))

    def on_console_message(message):
        if message.type != "error":
            return
        location = message.location
        source = location.get("url")
        if source:
            source += f":{location.get('lineNumber', 0)}:{location.get('columnNumber', 0)}"
        suffix = f" at {source}" if source else ""
        error = f"{label} console.error{suffix}: {message.text}"
        if (
            label == "Metabase"
            and METABASE_ASSET_CSP_BLOCK_MESSAGE in message.text
            and "action has been blocked." in message.text
        ):
            results.setdefault("metabase_asset_csp_events", []).append(error)
        else:
            results["errors"].append(error)

    page.on("console", on_console_message)
    page.on(
        "response",
        lambda response: results["errors"].append(
            f"{label} API response {response.status}: {response.url}"
        )
        if "/api/" in response.url and response.status >= 400
        else None,
    )
    page.on(
        "requestfailed",
        lambda request: results["errors"].append(
            f"{label} API request failed: {request.url} ({request.failure})"
        )
        if "/api/" in request.url
        else None,
    )


def _has_delhi_parameter(post_data: str | None, url: str) -> bool:
    if post_data:
        try:
            payload = json.loads(post_data)
        except json.JSONDecodeError:
            payload = {}
        parameters = payload.get("parameters", []) if isinstance(payload, dict) else []
        for parameter in parameters:
            value = parameter.get("value") if isinstance(parameter, dict) else None
            values = value if isinstance(value, list) else [value]
            if any(str(item).strip().lower() == "delhi" for item in values):
                return True
    query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    return any(value.strip().lower() == "delhi" for value in query.get("city", []))


def _run_with_playwright(
    frontend_url: str,
    airflow_url: str,
    mb_url: str,
    backend_url: str,
    airflow_pass: str,
    mb_token: str | None,
    dash_id: int | None,
    dashboard_detail: dict | None,
) -> dict:
    from playwright.sync_api import sync_playwright

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    results: dict = {
        "engine": "playwright",
        "screenshots": [],
        "errors": [],
        "security_events": [],
        "checks": {},
        "metabase_auto_refresh_wait_seconds": 0,
    }

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            try:
                health = _http_json(f"{backend_url}/api/v1/health")
                readiness = _http_json(f"{backend_url}/api/v1/readiness")
                results["checks"]["essential_api_requests_succeeded"] = (
                    health.get("status") == "ok"
                    and health.get("database_connected") is True
                    and readiness.get("ready") is True
                    and not readiness.get("missing_tables")
                    and not readiness.get("empty_tables")
                )
                if results["checks"]["essential_api_requests_succeeded"] is not True:
                    results["errors"].append("Backend health or analytical readiness response was unsuccessful")
            except Exception as exc:
                results["checks"]["essential_api_requests_succeeded"] = False
                results["errors"].append(f"Essential backend API probe failed: {type(exc).__name__}: {exc}")

            # 1. Desktop frontend routes + dark/light toggle
            ctx = browser.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            _track_browser_errors(page, "frontend desktop", results)

            desktop_routes = [
                ("/", "web_home_desktop.png", 2500),
                ("/overview", "web_overview_desktop.png", 2500),
                ("/map", "web_map_desktop.png", 3500),
                ("/air-quality", "web_air_quality_desktop.png", 2500),
                ("/risk", "web_risk_analysis_desktop.png", 2500),
                ("/forecasts", "web_forecasts_desktop.png", 2500),
                ("/pipeline", "web_pipeline_desktop.png", 2500),
            ]
            for route, fname, wait_ms in desktop_routes:
                response = page.goto(f"{frontend_url}{route}", wait_until="networkidle", timeout=45000)
                page.wait_for_timeout(wait_ms)
                if route == "/":
                    results["checks"]["frontend_application_loaded"] = (
                        response is not None
                        and 200 <= response.status < 300
                        and bool(page.locator("body").inner_text().strip())
                    )
                if response is None or not 200 <= response.status < 300:
                    results["errors"].append(
                        f"Frontend route {route} returned HTTP {response.status if response else 'no response'}"
                    )
                target = OUT_DIR / fname
                page.screenshot(path=str(target), full_page=False)
                results["screenshots"].append(str(target))

            # Verify dark -> light toggle on /overview
            page.goto(f"{frontend_url}/overview", wait_until="networkidle", timeout=45000)
            page.wait_for_timeout(1500)
            toggle_btn = page.get_by_role("button", name="Switch to light mode")
            if toggle_btn.count() == 1:
                toggle_btn.click()
                page.wait_for_timeout(700)
                has_light = page.evaluate("document.documentElement.classList.contains('light')")
                results["checks"]["theme_toggle_light_mode"] = bool(has_light)
                light_path = OUT_DIR / "web_overview_light_desktop.png"
                page.screenshot(path=str(light_path), full_page=False)
                results["screenshots"].append(str(light_path))
                dark_toggle = page.get_by_role("button", name="Switch to dark mode")
                if dark_toggle.count() == 1:
                    dark_toggle.click()
                    page.wait_for_timeout(500)
                    results["checks"]["theme_toggle_light_mode"] = (
                        results["checks"]["theme_toggle_light_mode"]
                        and not page.evaluate("document.documentElement.classList.contains('light')")
                    )
                else:
                    results["checks"]["theme_toggle_light_mode"] = False
            else:
                results["checks"]["theme_toggle_light_mode"] = False

            page.goto(frontend_url, wait_until="networkidle", timeout=45000)
            overview_link = page.locator("nav[aria-label='Primary navigation'] a[href='/overview']")
            if overview_link.count() == 1:
                overview_link.click()
                page.wait_for_url(f"{frontend_url}/overview", timeout=15000)
                results["checks"]["interactive_navigation"] = page.url.rstrip("/") == f"{frontend_url}/overview"
            else:
                results["checks"]["interactive_navigation"] = False

            # 1b. Frontend Metabase Hub status, dynamic link, popup navigation, fallback & error states
            try:
                mb_api_status = _http_json(f"{backend_url}/api/v1/metabase/status")
                mb_hub_resp = page.goto(f"{frontend_url}/metabase", wait_until="networkidle", timeout=45000)
                page.wait_for_timeout(1500)
                hub_badge = page.locator("[data-testid='metabase-status-badge']")
                hub_link = page.get_by_role("link", name="Open Environmental Intelligence Dashboard").first
                fallback_card = page.locator("[data-testid='metabase-embed-fallback']")
                results["checks"]["frontend_metabase_hub_loaded"] = (
                    mb_hub_resp is not None
                    and 200 <= mb_hub_resp.status < 300
                    and hub_badge.count() == 1
                )
                results["checks"]["frontend_metabase_status_verified"] = (
                    mb_api_status.get("dashboard_status") == "ready"
                    and dash_id is not None
                    and mb_api_status.get("dashboard_id") == dash_id
                    and "Dashboard Available" in (hub_badge.inner_text() if hub_badge.count() == 1 else "")
                )
                href_val = hub_link.get_attribute("href") if hub_link.count() == 1 else None
                results["checks"]["frontend_metabase_dashboard_link_valid"] = bool(
                    href_val and dash_id is not None and f"/dashboard/{dash_id}#refresh=" in href_val
                )
                results["checks"]["frontend_metabase_fallback_verified"] = (
                    fallback_card.count() == 1
                    and "X-Frame-Options" in fallback_card.inner_text()
                )
                hub_shot = OUT_DIR / "web_metabase_hub_desktop.png"
                page.screenshot(path=str(hub_shot), full_page=False)
                results["screenshots"].append(str(hub_shot))

                if mb_token and hub_link.count() == 1:
                    ctx.add_cookies([{"name": "metabase.SESSION", "value": mb_token, "url": mb_url}])
                    with page.expect_popup(timeout=30000) as popup_info:
                        hub_link.click()
                    opened_mb = popup_info.value
                    opened_mb.wait_for_load_state("networkidle", timeout=45000)
                    opened_mb.wait_for_timeout(2500)
                    opened_mb.wait_for_selector("text=KPI: Total cities monitored", timeout=30000)
                    opened_body = opened_mb.locator("body").inner_text()
                    opened_title = opened_mb.title()
                    results["checks"]["frontend_metabase_navigation_verified"] = (
                        f"/dashboard/{dash_id}" in opened_mb.url
                        and "login" not in opened_mb.url.lower()
                        and (
                            "India Environmental Intelligence Dashboard" in opened_body
                            or "India Environmental Intelligence Dashboard" in opened_title
                            or "KPI: Total cities monitored" in opened_body
                        )
                    )
                    opened_shot = OUT_DIR / "metabase_dashboard_opened_from_frontend.png"
                    opened_mb.screenshot(path=str(opened_shot), full_page=False)
                    results["screenshots"].append(str(opened_shot))
                    opened_mb.close()
                else:
                    results["checks"]["frontend_metabase_navigation_verified"] = False

                # Verify offline and provisioning_required UI states using an isolated browser context
                sim_ctx = browser.new_context(viewport={"width": 1280, "height": 800})
                sim_page = sim_ctx.new_page()
                sim_page.route(
                    "**/api/v1/metabase/status*",
                    lambda route: route.fulfill(
                        status=200,
                        content_type="application/json",
                        body=json.dumps({
                            "service_status": "offline",
                            "dashboard_status": "offline",
                            "dashboard_name": "India Environmental Intelligence Dashboard",
                            "dashboard_id": None,
                            "dashboard_url": None,
                            "metabase_home_url": mb_url,
                            "total_cards": None,
                            "total_filters": None,
                            "refresh_seconds": 300,
                            "embedding_available": False,
                            "message": "Metabase service is unreachable.",
                            "checked_at": "2026-12-11T12:00:00+05:30",
                        }),
                    ),
                )
                sim_page.goto(f"{frontend_url}/metabase", wait_until="networkidle", timeout=30000)
                offline_ok = "Metabase Offline" in sim_page.locator("[data-testid='metabase-status-badge']").inner_text()
                sim_page.unroute("**/api/v1/metabase/status*")
                sim_page.route(
                    "**/api/v1/metabase/status*",
                    lambda route: route.fulfill(
                        status=200,
                        content_type="application/json",
                        body=json.dumps({
                            "service_status": "online",
                            "dashboard_status": "provisioning_required",
                            "dashboard_name": "India Environmental Intelligence Dashboard",
                            "dashboard_id": None,
                            "dashboard_url": None,
                            "metabase_home_url": mb_url,
                            "total_cards": None,
                            "total_filters": None,
                            "refresh_seconds": 300,
                            "embedding_available": False,
                            "message": "Dashboard not found. Run provisioning.",
                            "checked_at": "2026-12-11T12:00:00+05:30",
                        }),
                    ),
                )
                sim_page.reload(wait_until="networkidle", timeout=30000)
                prov_ok = (
                    "Provisioning Required" in sim_page.locator("[data-testid='metabase-status-badge']").inner_text()
                    and sim_page.locator("[data-testid='metabase-setup-guide']").count() == 1
                )
                sim_ctx.close()
                if not (offline_ok and prov_ok):
                    results["errors"].append("Frontend Metabase Hub did not render offline or provisioning_required fallback states")
            except Exception as exc:
                results["errors"].append(f"Frontend Metabase Hub verification failed: {type(exc).__name__}: {exc}")

            # 2. Mobile viewport (390x844)
            mctx = browser.new_context(viewport={"width": 390, "height": 844})
            mpage = mctx.new_page()
            _track_browser_errors(mpage, "frontend mobile", results)
            for route, fname in [
                ("/", "web_home_mobile.png"),
                ("/overview", "web_overview_mobile.png"),
                ("/metabase", "web_metabase_hub_mobile.png"),
            ]:
                response = mpage.goto(f"{frontend_url}{route}", wait_until="networkidle", timeout=45000)
                mpage.wait_for_timeout(2000)
                if response is None or not 200 <= response.status < 300:
                    results["errors"].append(
                        f"Mobile frontend route {route} returned HTTP {response.status if response else 'no response'}"
                    )
                mpath = OUT_DIR / fname
                mpage.screenshot(path=str(mpath), full_page=False)
                results["screenshots"].append(str(mpath))
            results["checks"]["mobile_no_horizontal_overflow"] = mpage.evaluate(
                "document.documentElement.scrollWidth <= window.innerWidth + 2"
            )

            # 3. Airflow UI
            actx = browser.new_context(viewport={"width": 1440, "height": 900})
            apage = actx.new_page()
            _track_browser_errors(apage, "Airflow UI", results)
            apage.goto(f"{airflow_url}/login/", wait_until="domcontentloaded", timeout=30000)
            if apage.locator("input[name='username']").count() > 0:
                apage.fill("input[name='username']", "admin")
                apage.fill("input[name='password']", airflow_pass)
                apage.click("input[type='submit'], button[type='submit']")
                apage.wait_for_load_state("networkidle", timeout=30000)
            apage.goto(f"{airflow_url}/home", wait_until="networkidle", timeout=30000)
            apage.wait_for_timeout(2000)
            results["checks"]["airflow_home_rendered"] = (
                "DAG" in apage.locator("body").inner_text()
                and "login" not in apage.url.lower()
            )
            af_home = OUT_DIR / "airflow_dags_overview.png"
            apage.screenshot(path=str(af_home), full_page=False)
            results["screenshots"].append(str(af_home))

            apage.goto(f"{airflow_url}/dags/weather_master_pipeline_dag/grid", wait_until="networkidle", timeout=30000)
            apage.wait_for_timeout(2500)
            results["checks"]["airflow_master_grid_rendered"] = (
                "weather_master_pipeline_dag" in apage.locator("body").inner_text()
                and "login" not in apage.url.lower()
            )
            af_master = OUT_DIR / "airflow_master_pipeline_grid.png"
            apage.screenshot(path=str(af_master), full_page=False)
            results["screenshots"].append(str(af_master))

            # 4. Metabase dashboard, active filter, and genuine five-minute auto-refresh
            if not mb_token or not dash_id or dashboard_detail is None:
                results["errors"].append("Metabase authentication or the required dashboard is unavailable")
                for check_name in (
                    "metabase_dashboard_rendered",
                    "metabase_assets_loaded",
                    "metabase_city_filter_applied",
                    "metabase_refresh_configured",
                    "metabase_initial_queries_completed",
                    "metabase_auto_refresh_verified",
                    "metabase_refresh_timing_valid",
                    "metabase_filter_preserved_after_refresh",
                ):
                    results["checks"][check_name] = False
            else:
                mbctx = browser.new_context(viewport={"width": 1440, "height": 900})
                mbctx.add_cookies([{"name": "metabase.SESSION", "value": mb_token, "url": mb_url}])
                mbpage = mbctx.new_page()
                _track_browser_errors(mbpage, "Metabase", results)
                metabase_script_statuses: dict[str, int] = {}
                metabase_script_failures: set[str] = set()

                def on_metabase_script_response(response):
                    request_url = urllib.parse.urlparse(response.url)
                    if (
                        response.request.resource_type == "script"
                        and request_url.netloc == urllib.parse.urlparse(mb_url).netloc
                        and request_url.path.startswith("/app/dist/")
                    ):
                        metabase_script_statuses[response.url] = response.status
                        if not 200 <= response.status < 300:
                            results["errors"].append(
                                f"Metabase static script returned HTTP {response.status}: {response.url}"
                            )

                def on_metabase_script_failure(request):
                    request_url = urllib.parse.urlparse(request.url)
                    if (
                        request.resource_type == "script"
                        and request_url.netloc == urllib.parse.urlparse(mb_url).netloc
                        and request_url.path.startswith("/app/dist/")
                    ):
                        metabase_script_failures.add(request.url)
                        results["errors"].append(
                            f"Metabase static script request failed: {request.url} ({request.failure})"
                        )

                mbpage.on("response", on_metabase_script_response)
                mbpage.on("requestfailed", on_metabase_script_failure)
                dashcards = [
                    item
                    for item in (dashboard_detail or {}).get("dashcards", [])
                    if item.get("id") is not None and item.get("card_id") is not None
                ]
                expected_cards = {
                    str(item["id"]): str(item["card_id"])
                    for item in dashcards
                }
                expected_dashcard_ids = set(expected_cards)
                city_dashcard_ids = {
                    str(item["id"])
                    for item in dashcards
                    if any(
                        mapping.get("parameter_id") == "city-param"
                        for mapping in item.get("parameter_mappings", [])
                    )
                }
                if not expected_dashcard_ids or not city_dashcard_ids:
                    for check_name in (
                        "metabase_dashboard_rendered",
                        "metabase_assets_loaded",
                        "metabase_city_filter_applied",
                        "metabase_refresh_configured",
                        "metabase_initial_queries_completed",
                        "metabase_auto_refresh_verified",
                        "metabase_refresh_timing_valid",
                        "metabase_filter_preserved_after_refresh",
                    ):
                        results["checks"][check_name] = False
                    raise ValueError(
                        "Metabase dashboard detail has no query cards or no City-filtered cards"
                    )

                dashboard_queries: list[dict] = []
                pending_by_request: dict[object, dict] = {}
                request_phase = {"value": "initial"}
                query_activity = {"last": time.monotonic()}
                main_frame_navigations: list[float] = []
                dashboard_document_requests: list[float] = []

                def on_query_request(request):
                    request_dashboard_id, dashcard_id, card_id = _dashboard_query_identifiers(request.url)
                    if (
                        request_dashboard_id != str(dash_id)
                        or dashcard_id not in expected_cards
                        or expected_cards[dashcard_id] != card_id
                    ):
                        return
                    started = time.monotonic()
                    request_sequence = len(dashboard_queries) + 1
                    record = {
                        "query_event_id": request_sequence,
                        "query_identifier": f"{request_dashboard_id}/{dashcard_id}/{card_id}",
                        "dashcard_id": dashcard_id,
                        "card_id": card_id,
                        "phase": request_phase["value"],
                        "url": request.url,
                        "city_delhi": _has_delhi_parameter(request.post_data, request.url),
                        "request_started_monotonic": started,
                        "request_started_at_utc": datetime.now(timezone.utc).isoformat(),
                        "response_completed_monotonic": None,
                        "response_completed_at_utc": None,
                        "http_status": None,
                        "metabase_status": None,
                        "metabase_query_id": None,
                        "response_valid": None,
                        "row_count": None,
                        "column_count": None,
                    }
                    dashboard_queries.append(record)
                    pending_by_request[request] = record
                    query_activity["last"] = started

                def on_query_response(response):
                    record = pending_by_request.pop(response.request, None)
                    if record is None:
                        return
                    completed = time.monotonic()
                    record["http_status"] = response.status
                    record["response_completed_monotonic"] = completed
                    record["response_completed_at_utc"] = datetime.now(timezone.utc).isoformat()
                    query_activity["last"] = completed
                    try:
                        payload = response.json()
                    except Exception as exc:
                        payload = None
                        record["response_error"] = f"{type(exc).__name__}: {exc}"
                    record["metabase_status"] = (
                        payload.get("status") if isinstance(payload, dict) else None
                    )
                    record["metabase_query_id"] = (
                        payload.get("id") or payload.get("query_id")
                        if isinstance(payload, dict)
                        else None
                    )
                    response_valid, row_count, column_count = _valid_metabase_query_payload(payload)
                    record["response_valid"] = response.status < 400 and response_valid
                    record["row_count"] = row_count
                    record["column_count"] = column_count
                    if response.status >= 400:
                        results["errors"].append(
                            f"Metabase card query returned HTTP {response.status}: {response.url}"
                        )
                    elif not response_valid:
                        results["errors"].append(
                            f"Metabase card query did not return completed, valid result data: "
                            f"{record['query_identifier']}"
                        )

                def on_query_failure(request):
                    record = pending_by_request.pop(request, None)
                    if record is not None:
                        completed = time.monotonic()
                        record["response_completed_monotonic"] = completed
                        record["response_completed_at_utc"] = datetime.now(timezone.utc).isoformat()
                        record["response_valid"] = False
                        record["response_error"] = str(request.failure)
                        query_activity["last"] = completed
                        results["errors"].append(
                            f"Metabase card query request failed: {request.url} ({request.failure})"
                        )

                def on_main_frame_navigation(frame):
                    if frame == mbpage.main_frame:
                        main_frame_navigations.append(time.monotonic())

                def on_dashboard_document_request(request):
                    request_url = urllib.parse.urlparse(request.url)
                    if (
                        request.resource_type == "document"
                        and request_url.netloc == urllib.parse.urlparse(mb_url).netloc
                        and request_url.path.startswith("/dashboard/")
                    ):
                        dashboard_document_requests.append(time.monotonic())

                mbpage.on("request", on_query_request)
                mbpage.on("response", on_query_response)
                mbpage.on("requestfailed", on_query_failure)
                mbpage.on("framenavigated", on_main_frame_navigation)
                mbpage.on("request", on_dashboard_document_request)
                dash_url = f"{mb_url}/dashboard/{dash_id}?city=Delhi#refresh=300"
                navigation_started_monotonic = time.monotonic()
                navigation_started_utc = datetime.now(timezone.utc).isoformat()
                refresh_reference_monotonic = None
                refresh_reference_utc = None
                mbpage.goto(dash_url, wait_until="networkidle", timeout=60000)
                inline_handlers = mbpage.locator("*").evaluate_all(
                    """elements => elements.flatMap(element =>
                        Array.from(element.attributes)
                            .filter(attribute => /^on/i.test(attribute.name))
                            .map(attribute => ({
                                tag: element.tagName,
                                attribute: attribute.name,
                                value: attribute.value,
                                src: element.src || ""
                            }))
                    )"""
                )
                results["checks"]["metabase_assets_loaded"] = (
                    bool(metabase_script_statuses)
                    and not metabase_script_failures
                    and all(200 <= status < 300 for status in metabase_script_statuses.values())
                )
                if not results["checks"]["metabase_assets_loaded"]:
                    results["errors"].append(
                        "Metabase application script assets did not all load successfully"
                    )

                initial_baseline_monotonic = None
                initial_deadline = time.monotonic() + METABASE_INITIAL_QUERY_TIMEOUT_SECONDS
                while time.monotonic() < initial_deadline:
                    initial_records = [
                        record for record in dashboard_queries if record["phase"] == "initial"
                    ]
                    initial_successes = {
                        record["dashcard_id"]
                        for record in initial_records
                        if record["response_valid"] is True
                    }
                    initial_failure = any(
                        record["response_valid"] is False
                        for record in initial_records
                        if record["dashcard_id"] in expected_dashcard_ids
                    )
                    if initial_failure:
                        break
                    if (
                        expected_dashcard_ids.issubset(initial_successes)
                        and not any(record["phase"] == "initial" for record in pending_by_request.values())
                        and time.monotonic() - query_activity["last"] >= 2
                    ):
                        initial_baseline_monotonic = time.monotonic()
                        request_phase["value"] = "refresh"
                        refresh_reference_monotonic = initial_baseline_monotonic
                        refresh_reference_utc = datetime.now(timezone.utc).isoformat()
                        break
                    mbpage.wait_for_timeout(250)

                mb_shot = OUT_DIR / "metabase_dashboard_overview.png"
                mbpage.screenshot(path=str(mb_shot), full_page=False)
                results["screenshots"].append(str(mb_shot))

                current_url = mbpage.url
                body_text = mbpage.locator("body").inner_text()
                results["checks"]["metabase_refresh_configured"] = (
                    urllib.parse.urlparse(current_url).fragment == "refresh=300"
                )
                initial_city_successes = {
                    record["dashcard_id"]
                    for record in dashboard_queries
                    if record["phase"] == "initial"
                    and record["response_valid"] is True
                    and record["city_delhi"] is True
                }
                current_query = urllib.parse.parse_qs(urllib.parse.urlparse(current_url).query)
                city_filter_in_url = any(
                    value.strip().lower() == "delhi"
                    for value in current_query.get("city", [])
                )
                results["checks"]["metabase_city_filter_applied"] = (
                    city_filter_in_url
                    and city_dashcard_ids.issubset(initial_city_successes)
                )
                initial_query_check = evaluate_metabase_refresh(
                    dashboard_queries,
                    expected_dashcard_ids,
                    city_dashcard_ids,
                    current_url,
                    refresh_reference_monotonic,
                    initial_baseline_monotonic,
                    navigation_changed=False,
                )
                results["checks"]["metabase_initial_queries_completed"] = initial_query_check[
                    "metabase_initial_queries_completed"
                ]
                results["checks"]["metabase_dashboard_rendered"] = (
                    ("India Environmental Intelligence Dashboard" in body_text or "Highest-risk cities" in body_text)
                    and results["checks"]["metabase_initial_queries_completed"]
                )

                navigation_baseline = len(main_frame_navigations)
                document_baseline = len(dashboard_document_requests)
                refresh_completion_deadline = (
                    refresh_reference_monotonic
                    + METABASE_REFRESH_INTERVAL_SECONDS
                    + METABASE_REFRESH_TOLERANCE_SECONDS
                    + METABASE_REFRESH_COMPLETION_GRACE_SECONDS
                    if refresh_reference_monotonic is not None
                    else time.monotonic()
                )
                while initial_baseline_monotonic is not None and time.monotonic() < refresh_completion_deadline:
                    navigation_changed = (
                        len(main_frame_navigations) != navigation_baseline
                        or len(dashboard_document_requests) != document_baseline
                    )
                    refresh_check = evaluate_metabase_refresh(
                        dashboard_queries,
                        expected_dashcard_ids,
                        city_dashcard_ids,
                        mbpage.url,
                        refresh_reference_monotonic,
                        initial_baseline_monotonic,
                        navigation_changed,
                    )
                    if refresh_check["metabase_auto_refresh_verified"]:
                        if time.monotonic() - query_activity["last"] >= 2:
                            break
                    mbpage.wait_for_timeout(250)

                navigation_changed = (
                    len(main_frame_navigations) != navigation_baseline
                    or len(dashboard_document_requests) != document_baseline
                )
                refresh_check = evaluate_metabase_refresh(
                    dashboard_queries,
                    expected_dashcard_ids,
                    city_dashcard_ids,
                    mbpage.url,
                    refresh_reference_monotonic,
                    initial_baseline_monotonic,
                    navigation_changed,
                )
                results["checks"].update(refresh_check)
                results["checks"]["metabase_city_filter_applied"] = (
                    results["checks"]["metabase_city_filter_applied"]
                    and refresh_check["metabase_filter_preserved_after_refresh"]
                )
                results["metabase_auto_refresh_wait_seconds"] = round(
                    time.monotonic() - refresh_reference_monotonic, 1
                )
                results["metabase_refresh_reference"] = {
                    "kind": "initial_query_baseline",
                    "timestamp_utc": refresh_reference_utc,
                    "monotonic_seconds": refresh_reference_monotonic,
                    "dashboard_navigation_started_at_utc": navigation_started_utc,
                    "dashboard_navigation_started_monotonic": navigation_started_monotonic,
                    "interval_seconds": METABASE_REFRESH_INTERVAL_SECONDS,
                    "tolerance_seconds": METABASE_REFRESH_TOLERANCE_SECONDS,
                    "initial_baseline_monotonic": initial_baseline_monotonic,
                }
                results["metabase_query_events"] = dashboard_queries
                if not results["checks"]["metabase_initial_queries_completed"]:
                    results["errors"].append(
                        "Initial Metabase queries did not complete successfully for every dashboard card"
                    )
                if not results["checks"]["metabase_refresh_timing_valid"]:
                    results["errors"].append(
                        "Metabase card refresh did not start within the configured five-minute timing window"
                    )
                if navigation_changed:
                    results["errors"].append(
                        "Metabase dashboard navigated or reloaded while observing automatic refresh"
                    )
                csp_events = results.pop("metabase_asset_csp_events", [])
                if csp_events:
                    if _is_metabase_asset_fallback_csp_event(
                        csp_events,
                        inline_handlers,
                        metabase_script_statuses,
                        mb_url,
                    ):
                        results["security_events"].extend(csp_events)
                    else:
                        results["errors"].extend(csp_events)
                mb_after_refresh = OUT_DIR / "metabase_dashboard_after_auto_refresh.png"
                mbpage.screenshot(path=str(mb_after_refresh), full_page=False)
                results["screenshots"].append(str(mb_after_refresh))
        except Exception as exc:
            results["errors"].append(f"Playwright verification aborted: {type(exc).__name__}: {exc}")
        finally:
            browser.close()

    return results


def _find_chrome_executable() -> str | None:
    for candidate in [
        os.environ.get("CHROME_BIN"),
        shutil.which("chrome"),
        shutil.which("msedge"),
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    ]:
        if candidate and Path(candidate).exists():
            return candidate
    return None


def _run_with_chrome_cdp(
    frontend_url: str,
    airflow_url: str,
    mb_url: str,
    airflow_pass: str,
    mb_token: str | None,
    dash_id: int | None,
) -> dict:
    import websocket

    chrome_bin = _find_chrome_executable()
    if not chrome_bin:
        raise RuntimeError("Neither Playwright nor Chrome/Edge executable found.")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        debug_port = s.getsockname()[1]

    tmp_profile = tempfile.mkdtemp(prefix="cdp-shots-")
    proc = subprocess.Popen(
        [
            chrome_bin,
            "--headless=new",
            "--disable-gpu",
            "--no-sandbox",
            f"--remote-debugging-port={debug_port}",
            f"--user-data-dir={tmp_profile}",
            "about:blank",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    results: dict = {
        "engine": "chrome_cdp",
        "screenshots": [],
        "errors": [],
        "security_events": [],
        "checks": {name: False for name in REQUIRED_CHECKS},
    }
    ws = None
    try:
        ws_url = None
        for _ in range(30):
            try:
                targets = _http_json(f"http://127.0.0.1:{debug_port}/json/list")
                page_target = next((t for t in targets if t.get("type") == "page"), None)
                if page_target and "webSocketDebuggerUrl" in page_target:
                    ws_url = page_target["webSocketDebuggerUrl"]
                    break
            except Exception:
                time.sleep(0.4)
        if not ws_url:
            raise RuntimeError("Chrome DevTools CDP target did not open.")

        ws = websocket.create_connection(ws_url, timeout=30)
        msg_id = 1

        def cdp(method: str, params: dict | None = None) -> dict:
            nonlocal msg_id
            cid = msg_id
            msg_id += 1
            ws.send(json.dumps({"id": cid, "method": method, "params": params or {}}))
            while True:
                raw = json.loads(ws.recv())
                if raw.get("id") == cid:
                    if "error" in raw:
                        raise RuntimeError(f"CDP {method} error: {raw['error']}")
                    return raw.get("result", {})

        cdp("Page.enable")
        cdp("Runtime.enable")
        cdp("Network.enable")

        def capture(url: str, width: int, height: int, filename: str, wait_s: float = 3.0, js: str | None = None):
            cdp("Emulation.setDeviceMetricsOverride", {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": width < 600})
            cdp("Page.navigate", {"url": url})
            time.sleep(wait_s)
            if js:
                cdp("Runtime.evaluate", {"expression": js, "returnByValue": True})
                time.sleep(1.5)
            shot = cdp("Page.captureScreenshot", {"format": "png"})
            out_path = OUT_DIR / filename
            out_path.write_bytes(base64.b64decode(shot["data"]))
            results["screenshots"].append(str(out_path))

        # Frontend desktop + light mode + mobile
        for route, fname, wait_s in [
            ("/", "web_home_desktop.png", 3.0),
            ("/overview", "web_overview_desktop.png", 3.5),
            ("/map", "web_map_desktop.png", 4.5),
            ("/air-quality", "web_air_quality_desktop.png", 3.0),
            ("/risk", "web_risk_analysis_desktop.png", 3.0),
            ("/forecasts", "web_forecasts_desktop.png", 3.0),
            ("/pipeline", "web_pipeline_desktop.png", 3.0),
        ]:
            capture(f"{frontend_url}{route}", 1440, 900, fname, wait_s=wait_s)

        capture(
            f"{frontend_url}/overview",
            1440,
            900,
            "web_overview_light_desktop.png",
            wait_s=2.5,
            js="document.querySelector('button[aria-label*=\"light\"]')?.click();",
        )
        theme_light = cdp("Runtime.evaluate", {"expression": "document.documentElement.classList.contains('light')", "returnByValue": True})
        results["checks"]["theme_toggle_light_mode"] = bool(theme_light.get("result", {}).get("value"))
        cdp("Runtime.evaluate", {"expression": "document.querySelector('button[aria-label*=\"dark\"]')?.click();", "returnByValue": True})

        capture(f"{frontend_url}/", 390, 844, "web_home_mobile.png", wait_s=2.5)
        capture(f"{frontend_url}/overview", 390, 844, "web_overview_mobile.png", wait_s=2.5)
        no_overflow = cdp("Runtime.evaluate", {"expression": "document.documentElement.scrollWidth <= window.innerWidth + 2", "returnByValue": True})
        results["checks"]["mobile_no_horizontal_overflow"] = bool(no_overflow.get("result", {}).get("value"))

        # Airflow login & screens
        login_js = (
            f"var u=document.querySelector(\"input[name='username']\"),"
            f"p=document.querySelector(\"input[name='password']\");"
            f"if(u&&p){{u.value='admin';p.value={json.dumps(airflow_pass)};"
            f"(document.querySelector(\"input[type='submit'],button[type='submit']\"))?.click();}}"
        )
        capture(f"{airflow_url}/login/", 1440, 900, "airflow_dags_overview.png", wait_s=2.5, js=login_js)
        time.sleep(2.0)
        capture(f"{airflow_url}/home", 1440, 900, "airflow_dags_overview.png", wait_s=3.0)
        capture(f"{airflow_url}/dags/weather_master_pipeline_dag/grid", 1440, 900, "airflow_master_pipeline_grid.png", wait_s=3.5)

        # Metabase session cookie injection + #refresh=300 & City filter
        if mb_token and dash_id:
            cdp("Network.setCookie", {"name": "metabase.SESSION", "value": mb_token, "url": mb_url, "path": "/"})
            capture(f"{mb_url}/dashboard/{dash_id}?city=Delhi#refresh=300", 1440, 900, "metabase_dashboard_overview.png", wait_s=6.0)
            url_eval = cdp("Runtime.evaluate", {"expression": "window.location.href", "returnByValue": True})
            body_eval = cdp("Runtime.evaluate", {"expression": "document.body.innerText", "returnByValue": True})
            final_url = str(url_eval.get("result", {}).get("value", ""))
            body_text = str(body_eval.get("result", {}).get("value", ""))
            results["checks"]["metabase_dashboard_rendered"] = (
                "India Environmental Intelligence Dashboard" in body_text or "Highest-risk cities" in body_text
            )
            results["checks"]["metabase_auto_refresh_5min_hash"] = "refresh=300" in final_url
            results["checks"]["metabase_city_filter_applied"] = "city=Delhi" in final_url
    finally:
        if ws:
            try:
                ws.close()
            except Exception:
                pass
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        shutil.rmtree(tmp_profile, ignore_errors=True)

    results["errors"].append(
        "Chrome CDP fallback does not implement the mandatory API, navigation, and real Metabase "
        "auto-refresh checks; this run is explicitly unverified."
    )
    return results


def main() -> int:
    _load_dotenv(PROJECT_DIR / ".env")
    frontend_url = os.environ.get("FRONTEND_URL", "http://127.0.0.1:3001").rstrip("/")
    airflow_url = os.environ.get("AIRFLOW_URL", "http://127.0.0.1:8081").rstrip("/")
    mb_url = os.environ.get("METABASE_URL", "http://127.0.0.1:3000").rstrip("/")
    backend_url = os.environ.get("BACKEND_URL", "http://127.0.0.1:8000").rstrip("/")
    airflow_pass = os.environ.get("AIRFLOW_ADMIN_PASSWORD", "admin")
    mb_email = os.environ.get("METABASE_EMAIL", "")
    mb_pass = os.environ.get("METABASE_PASSWORD", "")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if any(OUT_DIR.iterdir()):
        res = {
            "engine": "not-started",
            "screenshots": [],
            "errors": ["Run-specific artifact directory was not empty before browser verification"],
            "checks": {},
        }
        failures = validate_browser_results(res)
        res["verification_status"] = "failure-diagnostics"
        res["verification_failures"] = failures
        (OUT_DIR / "verification_report.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
        print(json.dumps(res, indent=2))
        return 1

    auth_error = None
    mb_dashboard_detail = None
    if mb_email and mb_pass:
        try:
            mb_token, dash_id = _get_metabase_session(mb_url, mb_email, mb_pass)
            if dash_id is None or mb_token is None:
                raise ValueError("The required Metabase dashboard was not found")
            mb_dashboard_detail = _get_metabase_dashboard_detail(mb_url, mb_token, dash_id)
        except Exception as exc:
            mb_token, dash_id = None, None
            auth_error = f"Metabase authentication failed: {type(exc).__name__}: {exc}"
    else:
        mb_token, dash_id = None, None
        auth_error = "Metabase credentials were not configured"
    try:
        res = _run_with_playwright(
            frontend_url,
            airflow_url,
            mb_url,
            backend_url,
            airflow_pass,
            mb_token,
            dash_id,
            mb_dashboard_detail,
        )
    except ImportError:
        try:
            res = _run_with_chrome_cdp(
                frontend_url, airflow_url, mb_url, airflow_pass, mb_token, dash_id
            )
        except Exception as exc:
            res = {
                "engine": "chrome_cdp",
                "screenshots": [],
                "errors": [f"Chrome CDP verification failed: {type(exc).__name__}: {exc}"],
                "checks": {},
            }
    except Exception as exc:
        res = {
            "engine": "playwright",
            "screenshots": [],
            "errors": [f"Browser verification failed: {type(exc).__name__}: {exc}"],
            "checks": {},
        }

    if auth_error:
        res.setdefault("errors", []).append(auth_error)
    failures = validate_browser_results(res)
    res["verification_status"] = "passed" if not failures else "failure-diagnostics"
    res["verification_failures"] = failures
    report_path = OUT_DIR / "verification_report.json"
    report_path.write_text(json.dumps(res, indent=2), encoding="utf-8")

    print(json.dumps(res, indent=2))
    if failures:
        print("Browser verification failed:", file=sys.stderr)
        for failure in failures:
            print(f"- {failure}", file=sys.stderr)
    return browser_verification_exit_code(res)


if __name__ == "__main__":
    sys.exit(main())
