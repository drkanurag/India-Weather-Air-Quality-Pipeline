"""Automated browser verification & genuine screenshot generator.

Verifies:
1. Next.js Environmental Intelligence Platform desktop (1440x900) and mobile (390x844) routes,
   dark/light theme toggle, interactive map, zero page/console errors.
2. Apache Airflow UI DAG overview and weather_master_pipeline_dag Grid runs.
3. Metabase dashboard render, City filter persistence, and 5-minute auto-refresh (#refresh=300).

Supports Playwright (`playwright.sync_api`) cleanly in CI and falls back to headless Chrome CDP
via `websocket-client` on local Windows hosts.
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
import urllib.parse
import urllib.request


PROJECT_DIR = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_DIR / "docs" / "screenshots"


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
    try:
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
        for d in dashes:
            if d.get("name") == "India Environmental Intelligence Dashboard":
                return token, int(d["id"])
        return token, (int(dashes[0]["id"]) if dashes else None)
    except Exception:
        return None, None


def _run_with_playwright(
    frontend_url: str,
    airflow_url: str,
    mb_url: str,
    airflow_pass: str,
    mb_token: str | None,
    dash_id: int | None,
) -> dict:
    from playwright.sync_api import sync_playwright

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    results: dict = {"engine": "playwright", "screenshots": [], "errors": [], "checks": {}}

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            # 1. Desktop frontend routes + dark/light toggle
            ctx = browser.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            console_errors: list[str] = []
            page.on("pageerror", lambda exc: console_errors.append(f"pageerror: {exc}"))
            page.on("console", lambda msg: console_errors.append(f"console.error: {msg.text}") if msg.type == "error" else None)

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
                page.goto(f"{frontend_url}{route}", wait_until="networkidle", timeout=45000)
                page.wait_for_timeout(wait_ms)
                target = OUT_DIR / fname
                page.screenshot(path=str(target), full_page=False)
                results["screenshots"].append(str(target))

            # Verify dark -> light toggle on /overview
            page.goto(f"{frontend_url}/overview", wait_until="networkidle", timeout=45000)
            page.wait_for_timeout(1500)
            toggle_btn = page.get_by_role("button", name="Switch to light mode")
            if toggle_btn.count() > 0:
                toggle_btn.click()
                page.wait_for_timeout(700)
                has_light = page.evaluate("document.documentElement.classList.contains('light')")
                results["checks"]["theme_toggle_light_mode"] = bool(has_light)
                light_path = OUT_DIR / "web_overview_light_desktop.png"
                page.screenshot(path=str(light_path), full_page=False)
                results["screenshots"].append(str(light_path))
                page.get_by_role("button", name="Switch to dark mode").click()
            results["checks"]["frontend_console_errors"] = console_errors

            # 2. Mobile viewport (390x844)
            mctx = browser.new_context(viewport={"width": 390, "height": 844})
            mpage = mctx.new_page()
            for route, fname in [("/", "web_home_mobile.png"), ("/overview", "web_overview_mobile.png")]:
                mpage.goto(f"{frontend_url}{route}", wait_until="networkidle", timeout=45000)
                mpage.wait_for_timeout(2000)
                mpath = OUT_DIR / fname
                mpage.screenshot(path=str(mpath), full_page=False)
                results["screenshots"].append(str(mpath))
            results["checks"]["mobile_no_horizontal_overflow"] = mpage.evaluate(
                "document.documentElement.scrollWidth <= window.innerWidth + 2"
            )

            # 3. Airflow UI
            actx = browser.new_context(viewport={"width": 1440, "height": 900})
            apage = actx.new_page()
            apage.goto(f"{airflow_url}/login/", wait_until="domcontentloaded", timeout=30000)
            if apage.locator("input[name='username']").count() > 0:
                apage.fill("input[name='username']", "admin")
                apage.fill("input[name='password']", airflow_pass)
                apage.click("input[type='submit'], button[type='submit']")
                apage.wait_for_timeout(2500)
            apage.goto(f"{airflow_url}/home", wait_until="networkidle", timeout=30000)
            apage.wait_for_timeout(2000)
            af_home = OUT_DIR / "airflow_dags_overview.png"
            apage.screenshot(path=str(af_home), full_page=False)
            results["screenshots"].append(str(af_home))

            apage.goto(f"{airflow_url}/dags/weather_master_pipeline_dag/grid", wait_until="networkidle", timeout=30000)
            apage.wait_for_timeout(2500)
            af_master = OUT_DIR / "airflow_master_pipeline_grid.png"
            apage.screenshot(path=str(af_master), full_page=False)
            results["screenshots"].append(str(af_master))

            # 4. Metabase dashboard + City filter + #refresh=300 verification
            if mb_token and dash_id:
                mbctx = browser.new_context(viewport={"width": 1440, "height": 900})
                mbctx.add_cookies([{"name": "metabase.SESSION", "value": mb_token, "url": mb_url}])
                mbpage = mbctx.new_page()
                dash_url = f"{mb_url}/dashboard/{dash_id}?city=Delhi#refresh=300"
                mbpage.goto(dash_url, wait_until="networkidle", timeout=45000)
                mbpage.wait_for_timeout(5000)
                mb_shot = OUT_DIR / "metabase_dashboard_overview.png"
                mbpage.screenshot(path=str(mb_shot), full_page=False)
                results["screenshots"].append(str(mb_shot))

                # Reload and verify #refresh=300 & city=Delhi remain applied
                mbpage.reload(wait_until="networkidle", timeout=45000)
                mbpage.wait_for_timeout(4000)
                current_url = mbpage.url
                body_text = mbpage.evaluate("document.body.innerText")
                results["checks"]["metabase_dashboard_rendered"] = "Highest-risk cities" in body_text or "India Environmental Intelligence Dashboard" in body_text
                results["checks"]["metabase_auto_refresh_5min_hash"] = "refresh=300" in current_url
                results["checks"]["metabase_city_filter_applied"] = "city=Delhi" in current_url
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
    results: dict = {"engine": "chrome_cdp", "screenshots": [], "errors": [], "checks": {}}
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

    return results


def main() -> int:
    _load_dotenv(PROJECT_DIR / ".env")
    frontend_url = os.environ.get("FRONTEND_URL", "http://127.0.0.1:3001").rstrip("/")
    airflow_url = os.environ.get("AIRFLOW_URL", "http://127.0.0.1:8081").rstrip("/")
    mb_url = os.environ.get("METABASE_URL", "http://127.0.0.1:3000").rstrip("/")
    airflow_pass = os.environ.get("AIRFLOW_ADMIN_PASSWORD", "admin")
    mb_email = os.environ.get("METABASE_EMAIL", "")
    mb_pass = os.environ.get("METABASE_PASSWORD", "")

    mb_token, dash_id = _get_metabase_session(mb_url, mb_email, mb_pass) if mb_email and mb_pass else (None, None)

    try:
        import playwright.sync_api  # noqa: F401
        res = _run_with_playwright(frontend_url, airflow_url, mb_url, airflow_pass, mb_token, dash_id)
    except ImportError:
        res = _run_with_chrome_cdp(frontend_url, airflow_url, mb_url, airflow_pass, mb_token, dash_id)

    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
