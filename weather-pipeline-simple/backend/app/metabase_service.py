from datetime import datetime
import json
import logging
from pathlib import Path
import threading
import time

import httpx

from .config import get_settings, validate_http_url
from .db import IST, get_existing_tables, query_one

LOGGER = logging.getLogger(__name__)

_SESSION_LOCK = threading.Lock()
_SESSION_CACHE = {"token": None, "expires_at": 0.0, "base_url": None, "email": None}

REQUIRED_DATA_TABLES = (
    "weather_features_final",
    "weather_dashboard_latest",
    "city_risk_scores",
)


def build_metabase_dashboard_url(
    public_url: str,
    dashboard_id: int,
    refresh_seconds: int = 300,
) -> str:
    if not isinstance(dashboard_id, int) or isinstance(dashboard_id, bool) or dashboard_id <= 0:
        raise ValueError("Invalid Metabase dashboard ID")
    if not isinstance(refresh_seconds, int) or isinstance(refresh_seconds, bool) or refresh_seconds <= 0:
        raise ValueError("Invalid refresh interval")
    base_url = validate_http_url(public_url, "METABASE_PUBLIC_URL")
    return f"{base_url}/dashboard/{dashboard_id}#refresh={refresh_seconds}"


def _probe_public_base(public_url: str) -> str:
    return validate_http_url(public_url, "METABASE_PUBLIC_URL")


def read_persisted_dashboard_metadata(metadata_file: str | Path | None = None) -> dict | None:
    try:
        present = get_existing_tables(("metabase_dashboard_metadata",))
        if "metabase_dashboard_metadata" in present:
            row = query_one(
                """
                SELECT dashboard_id, dashboard_name, total_cards, total_filters,
                       refresh_seconds, provisioning_status, updated_at
                FROM metabase_dashboard_metadata
                ORDER BY updated_at DESC NULLS LAST, dashboard_id DESC
                LIMIT 1
                """
            )
            if row and row.get("dashboard_id"):
                return {
                    "dashboard_id": int(row["dashboard_id"]),
                    "dashboard_name": row.get("dashboard_name"),
                    "total_cards": row.get("total_cards"),
                    "total_filters": row.get("total_filters"),
                    "refresh_seconds": row.get("refresh_seconds"),
                    "provisioning_status": row.get("provisioning_status"),
                    "source": "postgres",
                }
    except Exception as exc:
        LOGGER.debug("Could not read metabase_dashboard_metadata table: %s", type(exc).__name__)

    if metadata_file:
        path = Path(metadata_file)
        if path.exists():
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, dict) and data.get("dashboard_id"):
                    return {
                        "dashboard_id": int(data["dashboard_id"]),
                        "dashboard_name": data.get("dashboard_name"),
                        "total_cards": data.get("total_cards"),
                        "total_filters": data.get("total_filters"),
                        "refresh_seconds": data.get("refresh_seconds"),
                        "provisioning_status": data.get("provisioning_status"),
                        "source": "file",
                    }
            except Exception as exc:
                LOGGER.debug("Could not parse Metabase metadata file: %s", type(exc).__name__)
    return None


def _analytical_tables_ready() -> tuple[bool, list[str]]:
    try:
        present = get_existing_tables(REQUIRED_DATA_TABLES)
        missing = [t for t in REQUIRED_DATA_TABLES if t not in present]
        if missing:
            return False, missing
        for tbl in REQUIRED_DATA_TABLES:
            row = query_one(f"SELECT COUNT(*) AS cnt FROM {tbl}")
            if not row or int(row.get("cnt") or 0) <= 0:
                return False, [tbl]
        return True, []
    except Exception:
        return False, list(REQUIRED_DATA_TABLES)


def _get_session_token(client: httpx.Client, internal_url: str, email: str, password: str, force: bool = False):
    now = time.monotonic()
    with _SESSION_LOCK:
        if (
            not force
            and _SESSION_CACHE["token"]
            and _SESSION_CACHE["base_url"] == internal_url
            and _SESSION_CACHE["email"] == email
            and now < _SESSION_CACHE["expires_at"]
        ):
            return _SESSION_CACHE["token"], None

    resp = client.post(
        f"{internal_url}/api/session",
        json={"username": email, "password": password},
    )
    if resp.status_code in (401, 403):
        return None, "authentication_failed"
    resp.raise_for_status()
    token = resp.json().get("id")
    if not token:
        return None, "authentication_failed"

    with _SESSION_LOCK:
        _SESSION_CACHE["token"] = token
        _SESSION_CACHE["base_url"] = internal_url
        _SESSION_CACHE["email"] = email
        _SESSION_CACHE["expires_at"] = now + 120.0
    return token, None


def _clear_session_token():
    with _SESSION_LOCK:
        _SESSION_CACHE["token"] = None
        _SESSION_CACHE["expires_at"] = 0.0


def _select_matching_dashboard(dashboards: list[dict], target_name: str) -> tuple[dict | None, int]:
    matches = [
        d
        for d in dashboards
        if isinstance(d, dict) and not d.get("archived") and d.get("name") == target_name
    ]
    if not matches:
        return None, 0
    if len(matches) == 1:
        return matches[0], 1
    # Prefer the lowest positive ID or most recently updated match deterministically
    matches_sorted = sorted(matches, key=lambda d: int(d.get("id") or 0))
    return matches_sorted[-1], len(matches)


def get_metabase_status(settings=None) -> dict:
    settings = settings or get_settings()
    checked_at = datetime.now(IST).isoformat()
    home_url = _probe_public_base(settings.metabase_public_url)
    internal_url = settings.metabase_internal_url
    dashboard_name = settings.metabase_dashboard_name
    refresh_seconds = settings.metabase_refresh_seconds

    base_payload = {
        "service_status": "unknown",
        "dashboard_status": "unknown",
        "dashboard_name": dashboard_name,
        "dashboard_id": None,
        "dashboard_url": None,
        "metabase_home_url": home_url,
        "total_cards": None,
        "total_filters": None,
        "refresh_seconds": refresh_seconds,
        "embedding_available": False,
        "stale_metadata_detected": False,
        "duplicate_dashboards_detected": 0,
        "message": "",
        "checked_at": checked_at,
    }

    try:
        with httpx.Client(timeout=3.5, follow_redirects=False, trust_env=False) as client:
            try:
                health_resp = client.get(f"{internal_url}/api/health")
            except httpx.RequestError:
                base_payload["service_status"] = "offline"
                base_payload["dashboard_status"] = "offline"
                base_payload["message"] = (
                    "Metabase service is unreachable. Start Docker services and verify port 3000."
                )
                return base_payload

            if health_resp.status_code != 200:
                base_payload["service_status"] = "starting"
                base_payload["dashboard_status"] = "starting"
                base_payload["message"] = (
                    f"Metabase is still initialising (HTTP {health_resp.status_code})."
                )
                return base_payload

            health_body = health_resp.json() if health_resp.content else {}
            if health_body.get("status") != "ok":
                base_payload["service_status"] = "starting"
                base_payload["dashboard_status"] = "starting"
                base_payload["message"] = "Metabase service is starting up."
                return base_payload

            base_payload["service_status"] = "online"

            # Check initial setup status and embedding headers
            props_resp = client.get(f"{internal_url}/api/session/properties")
            props = props_resp.json() if props_resp.status_code == 200 else {}
            if props.get("has-user-setup") is False:
                base_payload["dashboard_status"] = "setup_required"
                base_payload["message"] = (
                    "Metabase initial administrator setup is incomplete. Open Metabase Administration to create the admin account, then run provisioning."
                )
                return base_payload

            xfo = (props_resp.headers.get("x-frame-options") or "").upper()
            csp = (props_resp.headers.get("content-security-policy") or "").lower()
            embedding_enabled = bool(props.get("enable-embedding")) and xfo != "DENY" and "frame-ancestors 'none'" not in csp
            base_payload["embedding_available"] = embedding_enabled

            data_ready, missing_tables = _analytical_tables_ready()
            if not data_ready:
                base_payload["dashboard_status"] = "data_not_ready"
                base_payload["message"] = (
                    "Analytical tables are not yet populated ("
                    + ", ".join(missing_tables[:3])
                    + "). Trigger weather_master_pipeline_dag in Airflow before provisioning."
                )
                return base_payload

            persisted = read_persisted_dashboard_metadata(settings.metabase_metadata_file)

            if not settings.metabase_email or not settings.metabase_password:
                base_payload["dashboard_status"] = "authentication_required"
                if persisted:
                    base_payload["dashboard_id"] = persisted.get("dashboard_id")
                base_payload["message"] = (
                    "Server-side Metabase credentials are not configured; open Metabase Administration and sign in, or set METABASE_EMAIL and METABASE_PASSWORD for automated status discovery."
                )
                return base_payload

            token, auth_err = _get_session_token(
                client, internal_url, settings.metabase_email, settings.metabase_password
            )
            if auth_err or not token:
                base_payload["dashboard_status"] = "authentication_required"
                base_payload["message"] = (
                    "Metabase authentication failed for the configured service account. Verify METABASE_EMAIL and METABASE_PASSWORD."
                )
                return base_payload

            headers = {"X-Metabase-Session": token}
            dash_resp = client.get(f"{internal_url}/api/dashboard", headers=headers)
            if dash_resp.status_code == 401:
                _clear_session_token()
                token, auth_err = _get_session_token(
                    client,
                    internal_url,
                    settings.metabase_email,
                    settings.metabase_password,
                    force=True,
                )
                if auth_err or not token:
                    base_payload["dashboard_status"] = "authentication_required"
                    base_payload["message"] = "Metabase session expired and re-authentication failed."
                    return base_payload
                headers = {"X-Metabase-Session": token}
                dash_resp = client.get(f"{internal_url}/api/dashboard", headers=headers)

            dash_resp.raise_for_status()
            dashboards = dash_resp.json() if isinstance(dash_resp.json(), list) else []
            matched, match_count = _select_matching_dashboard(dashboards, dashboard_name)
            base_payload["duplicate_dashboards_detected"] = max(0, match_count - 1)

            if not matched:
                if persisted:
                    base_payload["stale_metadata_detected"] = True
                base_payload["dashboard_status"] = "provisioning_required"
                base_payload["message"] = (
                    f"Dashboard '{dashboard_name}' was not found in Metabase. Run provisioning to create or restore it."
                )
                return base_payload

            dash_id = int(matched["id"])
            if persisted and persisted.get("dashboard_id") != dash_id:
                base_payload["stale_metadata_detected"] = True

            detail_resp = client.get(f"{internal_url}/api/dashboard/{dash_id}", headers=headers)
            if detail_resp.status_code == 404:
                base_payload["stale_metadata_detected"] = True
                base_payload["dashboard_status"] = "provisioning_required"
                base_payload["message"] = (
                    f"Dashboard '{dashboard_name}' no longer exists in Metabase. Run provisioning to restore it."
                )
                return base_payload
            detail_resp.raise_for_status()
            detail = detail_resp.json()

            dashcards = detail.get("dashcards") if isinstance(detail.get("dashcards"), list) else []
            parameters = detail.get("parameters") if isinstance(detail.get("parameters"), list) else []
            total_cards = len(dashcards)
            total_filters = len(parameters)

            if total_cards == 0:
                base_payload["dashboard_id"] = dash_id
                base_payload["dashboard_status"] = "provisioning_required"
                base_payload["total_cards"] = 0
                base_payload["total_filters"] = total_filters
                base_payload["message"] = (
                    f"Dashboard '{dashboard_name}' exists (ID {dash_id}) but has 0 cards. Run provisioning to populate all 27 cards."
                )
                return base_payload

            db_resp = client.get(f"{internal_url}/api/database", headers=headers)
            dbs = db_resp.json().get("data", []) if db_resp.status_code == 200 else []
            weather_db = next(
                (
                    d
                    for d in dbs
                    if d.get("name") == "Weather Pipeline DB"
                    or d.get("details", {}).get("dbname") == settings.pg_db
                ),
                None,
            )
            if not weather_db:
                base_payload["dashboard_id"] = dash_id
                base_payload["dashboard_status"] = "degraded"
                base_payload["total_cards"] = total_cards
                base_payload["total_filters"] = total_filters
                base_payload["message"] = (
                    "Metabase dashboard exists, but the 'Weather Pipeline DB' analytics connection is missing. Run provisioning to restore it."
                )
                return base_payload

            dashboard_url = build_metabase_dashboard_url(home_url, dash_id, refresh_seconds)
            base_payload["dashboard_status"] = "ready"
            base_payload["dashboard_id"] = dash_id
            base_payload["dashboard_url"] = dashboard_url
            base_payload["total_cards"] = total_cards
            base_payload["total_filters"] = total_filters
            base_payload["embedding_available"] = bool(
                embedding_enabled and detail.get("enable_embedding")
            )
            base_payload["message"] = (
                f"Metabase dashboard is available (ID {dash_id}, {total_cards} cards, {total_filters} filters)."
            )
            if match_count > 1:
                base_payload["message"] += f" Note: {match_count} dashboards share this name."
            return base_payload
    except Exception as exc:
        safe_msg = settings.redact_secret(str(exc))
        LOGGER.warning("Metabase status check error (%s): %s", type(exc).__name__, safe_msg)
        base_payload["dashboard_status"] = "degraded"
        base_payload["message"] = "Unable to verify Metabase dashboard status cleanly right now."
        return base_payload
