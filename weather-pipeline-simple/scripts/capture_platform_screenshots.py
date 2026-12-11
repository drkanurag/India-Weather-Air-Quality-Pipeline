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
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid
import urllib.parse
import urllib.request


PROJECT_DIR = Path(__file__).resolve().parents[1]
RUN_ID = os.environ.get("GITHUB_RUN_ID")
RUN_ATTEMPT = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
RUN_DIRECTORY = f"{RUN_ID}-{RUN_ATTEMPT}" if RUN_ID else f"local-{uuid.uuid4().hex}"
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
    "airflow_home_rendered",
    "airflow_master_grid_rendered",
    "metabase_dashboard_rendered",
    "metabase_city_filter_applied",
    "metabase_refresh_configured",
    "metabase_auto_refresh_verified",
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


def _http_json(url: str) -> dict:
    req = urllib.request.Request(url)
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


def _track_browser_errors(page, label: str, results: dict) -> None:
    page.on("pageerror", lambda exc: results["errors"].append(f"{label} pageerror: {exc}"))
    page.on(
        "console",
        lambda msg: results["errors"].append(f"{label} console.error: {msg.text}")
        if msg.type == "error"
        else None,
    )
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


def _is_success_status(status: int | None) -> bool:
    return status is not None and 200 <= status < 300


def _run_with_playwright(
    frontend_url: str,
    airflow_url: str,
    mb_url: str,
    backend_url: str,
    airflow_pass: str,
    mb_token: str | None,
    dash_id: int | None,
) -> dict:
    from playwright.sync_api import sync_playwright

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    results: dict = {
        "engine": "playwright",
        "screenshots": [],
        "errors": [],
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

            # 2. Mobile viewport (390x844)
            mctx = browser.new_context(viewport={"width": 390, "height": 844})
            mpage = mctx.new_page()
            _track_browser_errors(mpage, "frontend mobile", results)
            for route, fname in [("/", "web_home_mobile.png"), ("/overview", "web_overview_mobile.png")]:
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
            if not mb_token or not dash_id:
                results["errors"].append("Metabase authentication or the required dashboard is unavailable")
                for check_name in (
                    "metabase_dashboard_rendered",
                    "metabase_city_filter_applied",
                    "metabase_refresh_configured",
                    "metabase_auto_refresh_verified",
                    "metabase_filter_preserved_after_refresh",
                ):
                    results["checks"][check_name] = False
            else:
                mbctx = browser.new_context(viewport={"width": 1440, "height": 900})
                mbctx.add_cookies([{"name": "metabase.SESSION", "value": mb_token, "url": mb_url}])
                mbpage = mbctx.new_page()
                _track_browser_errors(mbpage, "Metabase", results)
                dashboard_queries: list[dict] = []
                pending_by_url: dict[str, list[dict]] = {}

                def on_query_request(request):
                    if "/api/dashboard/" not in request.url or "/dashcard/" not in request.url or "/query" not in request.url:
                        return
                    record = {
                        "url": request.url,
                        "city_delhi": _has_delhi_parameter(request.post_data, request.url),
                        "status": None,
                    }
                    dashboard_queries.append(record)
                    pending_by_url.setdefault(request.url, []).append(record)

                def on_query_response(response):
                    pending = pending_by_url.get(response.url, [])
                    record = next((item for item in pending if item["status"] is None), None)
                    if record is None:
                        return
                    record["status"] = response.status
                    if response.status >= 400:
                        results["errors"].append(
                            f"Metabase card query returned HTTP {response.status}: {response.url}"
                        )

                def on_query_failure(request):
                    if request.url in pending_by_url:
                        results["errors"].append(
                            f"Metabase card query request failed: {request.url} ({request.failure})"
                        )

                mbpage.on("request", on_query_request)
                mbpage.on("response", on_query_response)
                mbpage.on("requestfailed", on_query_failure)
                dash_url = f"{mb_url}/dashboard/{dash_id}?city=Delhi#refresh=300"
                mbpage.goto(dash_url, wait_until="networkidle", timeout=60000)
                mbpage.wait_for_timeout(1000)
                mb_shot = OUT_DIR / "metabase_dashboard_overview.png"
                mbpage.screenshot(path=str(mb_shot), full_page=False)
                results["screenshots"].append(str(mb_shot))

                current_url = mbpage.url
                body_text = mbpage.locator("body").inner_text()
                results["checks"]["metabase_refresh_configured"] = "refresh=300" in current_url
                results["checks"]["metabase_dashboard_rendered"] = (
                    ("India Environmental Intelligence Dashboard" in body_text or "Highest-risk cities" in body_text)
                    and any(_is_success_status(item["status"]) for item in dashboard_queries)
                )
                results["checks"]["metabase_city_filter_applied"] = (
                    "city=Delhi" in current_url
                    and any(
                        item["city_delhi"] and _is_success_status(item["status"])
                        for item in dashboard_queries
                    )
                )

                initial_query_count = len(dashboard_queries)
                initial_navigation_count = 0

                def on_navigation(frame):
                    nonlocal initial_navigation_count
                    if frame == mbpage.main_frame:
                        initial_navigation_count += 1

                mbpage.on("framenavigated", on_navigation)
                stable_navigation_count = initial_navigation_count
                refresh_started = time.monotonic()
                refresh_deadline = refresh_started + 330
                while time.monotonic() < refresh_deadline and not any(
                    _is_success_status(item["status"])
                    for item in dashboard_queries[initial_query_count:]
                ):
                    mbpage.wait_for_timeout(5000)
                results["metabase_auto_refresh_wait_seconds"] = round(time.monotonic() - refresh_started, 1)
                refreshed_queries = dashboard_queries[initial_query_count:]
                results["checks"]["metabase_auto_refresh_verified"] = (
                    any(_is_success_status(item["status"]) for item in refreshed_queries)
                    and initial_navigation_count == stable_navigation_count
                )
                results["checks"]["metabase_filter_preserved_after_refresh"] = (
                    "city=Delhi" in mbpage.url
                    and any(
                        item["city_delhi"] and _is_success_status(item["status"])
                        for item in refreshed_queries
                    )
                )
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
    if mb_email and mb_pass:
        try:
            mb_token, dash_id = _get_metabase_session(mb_url, mb_email, mb_pass)
        except Exception as exc:
            mb_token, dash_id = None, None
            auth_error = f"Metabase authentication failed: {type(exc).__name__}: {exc}"
    else:
        mb_token, dash_id = None, None
        auth_error = "Metabase credentials were not configured"
    try:
        res = _run_with_playwright(
            frontend_url, airflow_url, mb_url, backend_url, airflow_pass, mb_token, dash_id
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
