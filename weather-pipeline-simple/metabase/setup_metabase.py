"""Provision 'India Environmental Intelligence Dashboard' idempotently via the Metabase API."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request


DASHBOARD_NAME = "India Environmental Intelligence Dashboard"

REQUIRED_FIELDS = (
    ("weather_features_final", "city"),
    ("weather_features_final", "date"),
    ("weather_features_final", "aqi_category"),
    ("weather_dashboard_latest", "city"),
    ("weather_dashboard_latest", "risk_category"),
    ("weather_dashboard_latest", "aqi_category"),
    ("city_risk_scores", "city"),
    ("city_risk_scores", "risk_category"),
    ("weather_live_readings", "city"),
    ("city_score_history", "city"),
    ("city_score_history", "observation_date"),
    ("city_score_history", "risk_category"),
    ("data_quality_reports", "city"),
    ("data_quality_reports", "report_date"),
)

RISK_CATEGORY_COLORS = {
    "Low": "#2E7D32",
    "Moderate": "#F9A825",
    "High": "#EF6C00",
    "Severe": "#C62828",
    "Insufficient Data": "#78909C",
}


def load_dotenv(env_path):
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def api_request(base_url, method, path, payload=None, token=None):
    url = f"{base_url.rstrip('/')}{path}"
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
    try:
        with opener.open(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Metabase API {method} {path} failed ({exc.code}): {detail}") from exc


def ensure_database(base_url, token, pg_user, pg_password):
    desired_details = {
        "host": "postgres",
        "port": 5432,
        "dbname": "weather_pipeline_db",
        "user": pg_user,
        "password": pg_password,
        "ssl": False,
    }
    dbs = api_request(base_url, "GET", "/api/database", token=token).get("data", [])
    for db in dbs:
        if db.get("name") == "Weather Pipeline DB" or db.get("details", {}).get("dbname") == "weather_pipeline_db":
            db_id = db["id"]
            current_user = db.get("details", {}).get("user")
            if current_user != pg_user:
                print(f"Updating existing Metabase DB connection (id={db_id}) user '{current_user}' -> '{pg_user}'")
            # Always synchronize connection details so existing connections enforce the read-only role.
            api_request(
                base_url,
                "PUT",
                f"/api/database/{db_id}",
                payload={
                    "name": db.get("name", "Weather Pipeline DB"),
                    "engine": "postgres",
                    "details": {**db.get("details", {}), **desired_details},
                    "auto_run_queries": True,
                },
                token=token,
            )
            api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)
            return db_id

    created = api_request(
        base_url,
        "POST",
        "/api/database",
        payload={
            "name": "Weather Pipeline DB",
            "engine": "postgres",
            "details": desired_details,
            "auto_run_queries": True,
        },
        token=token,
    )
    db_id = created["id"]
    api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)
    return db_id


def lookup_metadata_index(base_url, token, db_id):
    metadata = api_request(base_url, "GET", f"/api/database/{db_id}/metadata", token=token)
    index = {}
    available_tables = set()
    for table in metadata.get("tables", []):
        table_name = table.get("name")
        if table_name:
            available_tables.add(table_name)
        for field in table.get("fields", []):
            index[(table_name, field.get("name"))] = field["id"]

    field_ids = {}
    for table_name, col_name in REQUIRED_FIELDS:
        field_id = index.get((table_name, col_name))
        if field_id is None:
            raise RuntimeError(
                f"Field not found in Metabase metadata for table '{table_name}', column '{col_name}'. "
                "Ensure all pipeline DAGs have run and sync the database schema."
            )
        field_ids[(table_name, col_name)] = field_id
    return field_ids, available_tables


def lookup_field_ids(base_url, token, db_id):
    field_ids, _ = lookup_metadata_index(base_url, token, db_id)
    return field_ids


def build_field_filter_tag(tag_id, name, display_name, field_id, widget_type):
    return {
        "id": tag_id,
        "name": name,
        "display-name": display_name,
        "type": "dimension",
        "widget-type": widget_type,
        "dimension": ["field", field_id, None],
        "required": False,
    }


def _city_tag(tag_id, table, field_ids):
    return build_field_filter_tag(tag_id, "city", "City", field_ids[(table, "city")], "string/=")


def _date_tag(tag_id, table, col, field_ids):
    return build_field_filter_tag(tag_id, "date_range", "Date range", field_ids[(table, col)], "date/all-options")


def _risk_cat_tag(tag_id, table, field_ids):
    return build_field_filter_tag(
        tag_id, "risk_category", "Environmental risk category", field_ids[(table, "risk_category")], "string/="
    )


def _aqi_cat_tag(tag_id, table, field_ids):
    return build_field_filter_tag(
        tag_id, "aqi_category", "AQI category", field_ids[(table, "aqi_category")], "string/="
    )


def dashboard_parameters():
    return [
        {"id": "city-param", "name": "City", "slug": "city", "type": "string/="},
        {"id": "date-param", "name": "Date range", "slug": "date_range", "type": "date/all-options"},
        {"id": "risk-cat-param", "name": "Environmental risk category", "slug": "risk_category", "type": "string/="},
        {"id": "aqi-cat-param", "name": "AQI category", "slug": "aqi_category", "type": "string/="},
    ]


def card_definitions(db_id, field_ids, available_tables=None):
    cards = [
        # --- Row 0: 8 KPI Summary Cards ---
        {
            "name": "KPI: Total cities monitored",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": "SELECT COUNT(DISTINCT city) AS total_cities FROM weather_dashboard_latest;"},
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 0, "size_x": 3, "size_y": 3},
            "parameter_mappings": [],
        },
        {
            "name": "KPI: Avg city max daily AQI (US AQI)",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT ROUND(AVG(aqi_max)::numeric, 1) AS avg_max_daily_aqi\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]];"
                    ),
                    "template-tags": {
                        "city": _city_tag("kpi-aqi-city", "weather_dashboard_latest", field_ids),
                        "risk_category": _risk_cat_tag("kpi-aqi-rcat", "weather_dashboard_latest", field_ids),
                        "aqi_category": _aqi_cat_tag("kpi-aqi-acat", "weather_dashboard_latest", field_ids),
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 3, "size_x": 3, "size_y": 3},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "risk-cat-param", "target": ["dimension", ["template-tag", "risk_category"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "KPI: Highest environmental risk score",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": "SELECT MAX(risk_score) AS max_risk_score FROM weather_dashboard_latest WHERE score_status = 'OK';"},
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 6, "size_x": 3, "size_y": 3},
            "parameter_mappings": [],
        },
        {
            "name": "KPI: Highest-risk city",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city FROM weather_dashboard_latest\n"
                        "WHERE score_status = 'OK'\n"
                        "ORDER BY risk_score DESC, aqi_max DESC NULLS LAST, city\n"
                        "LIMIT 1;"
                    )
                },
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 9, "size_x": 3, "size_y": 3},
            "parameter_mappings": [],
        },
        {
            "name": "KPI: Average daily temperature (°C)",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT ROUND(AVG(temp_mean)::numeric, 1) AS avg_temp_c\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE 1=1 [[AND {{city}}]];"
                    ),
                    "template-tags": {
                        "city": _city_tag("kpi-temp-city", "weather_dashboard_latest", field_ids),
                    },
                },
            },
            "visualization_settings": {"scalar.suffix": " °C"},
            "pos": {"row": 0, "col": 12, "size_x": 3, "size_y": 3},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
            ],
        },
        {
            "name": "KPI: Data completeness (%)",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT ROUND(AVG(completeness_pct)::numeric, 1) AS completeness_pct\n"
                        "FROM data_quality_reports\n"
                        "WHERE report_date = (SELECT MAX(report_date) FROM data_quality_reports);"
                    )
                },
            },
            "visualization_settings": {"scalar.suffix": " %"},
            "pos": {"row": 0, "col": 15, "size_x": 3, "size_y": 3},
            "parameter_mappings": [],
        },
        {
            "name": "KPI: API ingestion success rate (%)",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT ROUND(actual_value::numeric, 1) AS api_success_pct\n"
                        "FROM pipeline_kpi_metrics\n"
                        "WHERE kpi_name = 'api_ingestion_success_rate_pct'\n"
                        "ORDER BY run_date DESC LIMIT 1;"
                    )
                },
            },
            "visualization_settings": {"scalar.suffix": " %"},
            "pos": {"row": 3, "col": 0, "size_x": 4, "size_y": 3},
            "parameter_mappings": [],
        },
        {
            "name": "KPI: Latest live refresh (IST)",
            "display": "scalar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT CASE\n"
                        "           WHEN MAX(observed_at) IS NULL THEN 'NO DATA'\n"
                        "           WHEN MAX(observed_at) >= NOW() - INTERVAL '90 minutes'\n"
                        "           THEN TO_CHAR(MAX(observed_at) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI \"IST (FRESH)\"')\n"
                        "           ELSE TO_CHAR(MAX(observed_at) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI \"IST (STALE)\"')\n"
                        "       END AS latest_refresh_ist\n"
                        "FROM weather_live_readings;"
                    )
                },
            },
            "visualization_settings": {},
            "pos": {"row": 3, "col": 4, "size_x": 5, "size_y": 3},
            "parameter_mappings": [],
        },
        # --- 12 Core Analytical Visualisations ---
        {
            "name": "1. Highest-risk cities",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, risk_score, aqi_max, risk_category\n"
                        "FROM weather_dashboard_top_risk_cities\n"
                        "ORDER BY risk_score DESC, aqi_max DESC NULLS LAST, city;"
                    )
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["city"],
                "graph.metrics": ["risk_score"],
                "graph.y_axis.title_text": "Risk Score (0-9)",
            },
            "pos": {"row": 6, "col": 0, "size_x": 9, "size_y": 6},
            "parameter_mappings": [],
        },
        {
            "name": "2. Latest city-wise snapshot",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, date AS observation_date,\n"
                        "       CASE WHEN date >= ((NOW() AT TIME ZONE 'Asia/Kolkata')::date - 1) THEN 'CURRENT' ELSE 'STALE' END AS data_freshness,\n"
                        "       ROUND(temp_mean::numeric, 1) AS temp_mean_c,\n"
                        "       ROUND(apparent_temp_max::numeric, 1) AS feels_like_max_c,\n"
                        "       ROUND(rain_sum_mm::numeric, 1) AS rain_mm,\n"
                        "       ROUND(pm25_mean::numeric, 1) AS pm25_ug_m3,\n"
                        "       ROUND(aqi_max::numeric, 0) AS us_aqi_max,\n"
                        "       aqi_category, risk_score, risk_category,\n"
                        "       data_completeness_pct, score_confidence\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]]\n"
                        "ORDER BY risk_score DESC NULLS LAST, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("snap-city", "weather_dashboard_latest", field_ids),
                        "risk_category": _risk_cat_tag("snap-rcat", "weather_dashboard_latest", field_ids),
                        "aqi_category": _aqi_cat_tag("snap-acat", "weather_dashboard_latest", field_ids),
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 6, "col": 9, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "risk-cat-param", "target": ["dimension", ["template-tag", "risk_category"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "3. Historical AQI trend (US AQI)",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT date, city, aqi_max\n"
                        "FROM weather_features_final\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{aqi_category}}]]\n"
                        "ORDER BY date, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("aqi-city", "weather_features_final", field_ids),
                        "date_range": _date_tag("aqi-date", "weather_features_final", "date", field_ids),
                        "aqi_category": _aqi_cat_tag("aqi-acat", "weather_features_final", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["date", "city"],
                "graph.metrics": ["aqi_max"],
                "graph.y_axis.title_text": "Max US AQI",
            },
            "pos": {"row": 12, "col": 0, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "4. Risk score breakdown",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, aqi_points, pm25_trend_points, heat_points,\n"
                        "       rain_points, humidity_points\n"
                        "FROM city_risk_scores\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]]\n"
                        "ORDER BY risk_score DESC NULLS LAST, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("brk-city", "city_risk_scores", field_ids),
                        "risk_category": _risk_cat_tag("brk-rcat", "city_risk_scores", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "stackable.stack_type": "stacked",
                "graph.dimensions": ["city"],
                "graph.metrics": [
                    "aqi_points",
                    "pm25_trend_points",
                    "heat_points",
                    "rain_points",
                    "humidity_points",
                ],
                "graph.y_axis.title_text": "Points (Max 9)",
            },
            "pos": {"row": 12, "col": 9, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "risk-cat-param", "target": ["dimension", ["template-tag", "risk_category"]]},
            ],
        },
        {
            "name": "5. Live temperature (°C, last 24h)",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT observed_at, city, temperature_2m\n"
                        "FROM weather_live_readings\n"
                        "WHERE observed_at >= NOW() - INTERVAL '24 hours'\n"
                        "  AND NOT is_stale_or_mismatched\n"
                        "  AND temperature_2m IS NOT NULL\n"
                        "  [[AND {{city}}]]\n"
                        "ORDER BY observed_at, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("live-temp-city", "weather_live_readings", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["observed_at", "city"],
                "graph.metrics": ["temperature_2m"],
                "graph.y_axis.title_text": "Temperature (°C)",
            },
            "pos": {"row": 18, "col": 0, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
            ],
        },
        {
            "name": "6. Historical risk score",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT observation_date, city, risk_score\n"
                        "FROM city_score_history\n"
                        "WHERE score_status = 'OK'\n"
                        "  [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{risk_category}}]]\n"
                        "ORDER BY observation_date, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("hist-city", "city_score_history", field_ids),
                        "date_range": _date_tag("hist-date", "city_score_history", "observation_date", field_ids),
                        "risk_category": _risk_cat_tag("hist-rcat", "city_score_history", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["observation_date", "city"],
                "graph.metrics": ["risk_score"],
                "graph.y_axis.title_text": "Risk Score (0-9)",
            },
            "pos": {"row": 18, "col": 9, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
                {"parameter_id": "risk-cat-param", "target": ["dimension", ["template-tag", "risk_category"]]},
            ],
        },
        {
            "name": "7. Live AQI monitoring (US AQI, last 24h)",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT observed_at, city, us_aqi\n"
                        "FROM weather_live_readings\n"
                        "WHERE observed_at >= NOW() - INTERVAL '24 hours'\n"
                        "  AND NOT is_stale_or_mismatched\n"
                        "  AND us_aqi IS NOT NULL\n"
                        "  [[AND {{city}}]]\n"
                        "ORDER BY observed_at, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("live-aqi-city", "weather_live_readings", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["observed_at", "city"],
                "graph.metrics": ["us_aqi"],
                "graph.y_axis.title_text": "US AQI",
            },
            "pos": {"row": 24, "col": 0, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
            ],
        },
        {
            "name": "8. PM2.5 and PM10 comparison (µg/m³)",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, ROUND(pm25_mean::numeric, 1) AS pm25_ug_m3,\n"
                        "       ROUND(pm10_mean::numeric, 1) AS pm10_ug_m3\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]]\n"
                        "ORDER BY pm25_mean DESC NULLS LAST, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("pm-city", "weather_dashboard_latest", field_ids),
                        "risk_category": _risk_cat_tag("pm-rcat", "weather_dashboard_latest", field_ids),
                        "aqi_category": _aqi_cat_tag("pm-acat", "weather_dashboard_latest", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["city"],
                "graph.metrics": ["pm25_ug_m3", "pm10_ug_m3"],
                "graph.y_axis.title_text": "Concentration (µg/m³)",
            },
            "pos": {"row": 24, "col": 9, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "risk-cat-param", "target": ["dimension", ["template-tag", "risk_category"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "9. Temperature vs AQI relationship",
            "display": "scatter",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT temp_mean, aqi_max, city\n"
                        "FROM weather_features_final\n"
                        "WHERE temp_mean IS NOT NULL AND aqi_max IS NOT NULL\n"
                        "  [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{aqi_category}}]];"
                    ),
                    "template-tags": {
                        "city": _city_tag("scat-city", "weather_features_final", field_ids),
                        "date_range": _date_tag("scat-date", "weather_features_final", "date", field_ids),
                        "aqi_category": _aqi_cat_tag("scat-acat", "weather_features_final", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["temp_mean"],
                "graph.metrics": ["aqi_max"],
                "graph.x_axis.title_text": "Mean Temperature (°C)",
                "graph.y_axis.title_text": "Max US AQI",
            },
            "pos": {"row": 30, "col": 0, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "10. City-wise rainfall comparison (mm)",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, ROUND(COALESCE(SUM(rain_sum_mm), 0)::numeric, 1) AS total_rainfall_mm\n"
                        "FROM weather_features_final\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]]\n"
                        "GROUP BY city\n"
                        "ORDER BY total_rainfall_mm DESC, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("rain-city", "weather_features_final", field_ids),
                        "date_range": _date_tag("rain-date", "weather_features_final", "date", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["city"],
                "graph.metrics": ["total_rainfall_mm"],
                "graph.y_axis.title_text": "Total Rainfall (mm)",
            },
            "pos": {"row": 30, "col": 9, "size_x": 9, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
            ],
        },
        {
            "name": "11. Environmental risk category distribution",
            "display": "pie",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT risk_category, COUNT(*) AS city_count\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{aqi_category}}]]\n"
                        "GROUP BY risk_category\n"
                        "ORDER BY city_count DESC;"
                    ),
                    "template-tags": {
                        "city": _city_tag("donut-city", "weather_dashboard_latest", field_ids),
                        "aqi_category": _aqi_cat_tag("donut-acat", "weather_dashboard_latest", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "pie.dimension": "risk_category",
                "pie.metric": "city_count",
                "pie.show_legend": True,
                "pie.percent_visibility": "inside",
                "pie.colors": RISK_CATEGORY_COLORS,
            },
            "pos": {"row": 36, "col": 0, "size_x": 8, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "12. City-wise weekly pollution intensity (weekly matrix)",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "WITH weekly_anchor AS (\n"
                        "    SELECT DATE_TRUNC('week', MAX(date))::date AS current_week\n"
                        "    FROM weather_features_final\n"
                        ")\n"
                        "SELECT weather_features_final.city,\n"
                        "       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week - INTERVAL '21 days' THEN weather_features_final.aqi_max END)::numeric, 1) AS week_3_ago_aqi,\n"
                        "       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week - INTERVAL '14 days' THEN weather_features_final.aqi_max END)::numeric, 1) AS week_2_ago_aqi,\n"
                        "       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week - INTERVAL '7 days' THEN weather_features_final.aqi_max END)::numeric, 1) AS last_week_aqi,\n"
                        "       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week THEN weather_features_final.aqi_max END)::numeric, 1) AS current_week_aqi,\n"
                        "       ROUND(AVG(weather_features_final.aqi_max)::numeric, 1) AS overall_avg_max_us_aqi\n"
                        "FROM weather_features_final\n"
                        "CROSS JOIN weekly_anchor\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{aqi_category}}]]\n"
                        "GROUP BY weather_features_final.city\n"
                        "ORDER BY overall_avg_max_us_aqi DESC NULLS LAST, weather_features_final.city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("piv-city", "weather_features_final", field_ids),
                        "date_range": _date_tag("piv-date", "weather_features_final", "date", field_ids),
                        "aqi_category": _aqi_cat_tag("piv-acat", "weather_features_final", field_ids),
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 36, "col": 8, "size_x": 10, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        # --- Data Quality & Pipeline Performance Section ---
        {
            "name": "DQ: Data quality report by city & dataset",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT report_date, dataset_name, city, completeness_pct,\n"
                        "       missing_values_count, missing_dates_count, missing_observations_count,\n"
                        "       duplicate_records_count, ingestion_duplicates_detected,\n"
                        "       out_of_range_count, quality_status, notes\n"
                        "FROM data_quality_reports\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]]\n"
                        "ORDER BY report_date DESC, dataset_name, city;"
                    ),
                    "template-tags": {
                        "city": _city_tag("dq-city", "data_quality_reports", field_ids),
                        "date_range": _date_tag("dq-date", "data_quality_reports", "report_date", field_ids),
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 42, "col": 0, "size_x": 10, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
            ],
        },
        {
            "name": "DQ: Pipeline KPI scorecard (actual vs target)",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT run_date, kpi_name, actual_value, target_value, unit, kpi_status, source_table\n"
                        "FROM pipeline_kpi_metrics\n"
                        "WHERE run_date = (SELECT MAX(run_date) FROM pipeline_kpi_metrics)\n"
                        "ORDER BY kpi_name;"
                    )
                },
            },
            "visualization_settings": {},
            "pos": {"row": 42, "col": 10, "size_x": 8, "size_y": 6},
            "parameter_mappings": [],
        },
        {
            "name": "DQ: Live timestamp sync & freshness",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT DISTINCT ON (city) city,\n"
                        "       weather_observed_at AT TIME ZONE 'Asia/Kolkata' AS weather_ist,\n"
                        "       air_quality_observed_at AT TIME ZONE 'Asia/Kolkata' AS aq_ist,\n"
                        "       timestamp_diff_minutes,\n"
                        "       ROUND(EXTRACT(EPOCH FROM (NOW() - observed_at)) / 60.0, 1) AS age_minutes,\n"
                        "       CASE\n"
                        "           WHEN observed_at < NOW() - INTERVAL '90 minutes' THEN 'STALE'\n"
                        "           WHEN is_stale_or_mismatched THEN sync_status\n"
                        "           ELSE 'FRESH'\n"
                        "       END AS dynamic_freshness,\n"
                        "       sync_status, is_stale_or_mismatched, invalid_values_count\n"
                        "FROM weather_live_readings\n"
                        "WHERE 1=1 [[AND {{city}}]]\n"
                        "ORDER BY city, observed_at DESC;"
                    ),
                    "template-tags": {
                        "city": _city_tag("sync-city", "weather_live_readings", field_ids),
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 48, "col": 0, "size_x": 18, "size_y": 5},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
            ],
        },
        # --- Geographical Map & Optional Forecast / Anomaly Section ---
        {
            "name": "Geo: India City Risk & AQI Map",
            "display": "map",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, latitude, longitude, risk_score, risk_category,\n"
                        "       ROUND(aqi_max::numeric, 0) AS us_aqi_max,\n"
                        "       ROUND(pm25_mean::numeric, 1) AS pm25_ug_m3,\n"
                        "       ROUND(temp_mean::numeric, 1) AS temp_mean_c\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE latitude IS NOT NULL AND longitude IS NOT NULL\n"
                        "  [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]];"
                    ),
                    "template-tags": {
                        "city": _city_tag("map-city", "weather_dashboard_latest", field_ids),
                        "risk_category": _risk_cat_tag("map-rcat", "weather_dashboard_latest", field_ids),
                        "aqi_category": _aqi_cat_tag("map-acat", "weather_dashboard_latest", field_ids),
                    },
                },
            },
            "visualization_settings": {
                "map.type": "pin",
                "map.latitude_column": "latitude",
                "map.longitude_column": "longitude",
            },
            "pos": {"row": 53, "col": 0, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "risk-cat-param", "target": ["dimension", ["template-tag", "risk_category"]]},
                {"parameter_id": "aqi-cat-param", "target": ["dimension", ["template-tag", "aqi_category"]]},
            ],
        },
        {
            "name": "Analytics: 7-day temperature forecast (°C)",
            "optional_table": "weather_7d_forecast",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT forecast_date, city, temperature_2m_max\n"
                        "FROM weather_7d_forecast\n"
                        "ORDER BY forecast_date, city;"
                    )
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["forecast_date", "city"],
                "graph.metrics": ["temperature_2m_max"],
                "graph.y_axis.title_text": "Forecast Max Temp (°C)",
            },
            "pos": {"row": 53, "col": 9, "size_x": 9, "size_y": 7},
            "parameter_mappings": [],
        },
        {
            "name": "Analytics: Next-day PM2.5 ML forecast vs baseline",
            "optional_table": "city_pm25_forecasts",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT forecast_date, city, predicted_pm25, persistence_baseline_pm25,\n"
                        "       model_name, validation_mae, model_mae, baseline_mae, baseline_7d_mae, beats_baseline\n"
                        "FROM city_pm25_forecasts\n"
                        "WHERE forecast_date = (SELECT MAX(forecast_date) FROM city_pm25_forecasts)\n"
                        "ORDER BY predicted_pm25 DESC;"
                    )
                },
            },
            "visualization_settings": {},
            "pos": {"row": 60, "col": 0, "size_x": 9, "size_y": 6},
            "parameter_mappings": [],
        },
        {
            "name": "Analytics: Environmental anomalies (MAD z-score)",
            "optional_table": "city_environmental_anomalies",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT date, city, metric_name, observed_value, baseline_mean,\n"
                        "       z_score, anomaly_direction\n"
                        "FROM city_environmental_anomalies\n"
                        "ORDER BY date DESC, ABS(z_score) DESC\n"
                        "LIMIT 50;"
                    )
                },
            },
            "visualization_settings": {},
            "pos": {"row": 60, "col": 9, "size_x": 9, "size_y": 6},
            "parameter_mappings": [],
        },
    ]
    if available_tables is None:
        return cards
    return [
        card
        for card in cards
        if not card.get("optional_table") or card["optional_table"] in available_tables
    ]


def upsert_card(base_url, token, existing_cards, spec):
    payload = {
        "name": spec["name"],
        "display": spec["display"],
        "dataset_query": spec["dataset_query"],
        "visualization_settings": spec["visualization_settings"],
    }
    existing = existing_cards.get(spec["name"])
    if existing:
        card_id = existing["id"]
        saved = api_request(base_url, "PUT", f"/api/card/{card_id}", payload=payload, token=token)
        print(f"Updated card '{spec['name']}' (id={saved['id']})")
        return saved

    saved = api_request(base_url, "POST", "/api/card", payload=payload, token=token)
    print(f"Created card '{spec['name']}' (id={saved['id']})")
    return saved


def select_dashboard(dashboards, target_name, preferred_id=None):
    matches = [
        d
        for d in dashboards
        if isinstance(d, dict)
        and not d.get("archived")
        and d.get("name") == target_name
        and isinstance(d.get("id"), int)
        and not isinstance(d.get("id"), bool)
        and d["id"] > 0
    ]
    if not matches:
        return None, 0
    if preferred_id is not None:
        for d in matches:
            if d["id"] == preferred_id:
                return d, len(matches)
    selected = max(matches, key=lambda d: d["id"])
    return selected, len(matches)


def read_preferred_dashboard_id(metadata_file, dashboard_name, pg_conn_kwargs=None):
    if pg_conn_kwargs and pg_conn_kwargs.get("password"):
        try:
            import psycopg2

            with psycopg2.connect(**pg_conn_kwargs) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM information_schema.tables
                            WHERE table_schema = 'public' AND table_name = 'metabase_dashboard_metadata'
                        )
                        """
                    )
                    if cur.fetchone()[0]:
                        cur.execute(
                            """
                            SELECT dashboard_id FROM metabase_dashboard_metadata
                            WHERE dashboard_name = %s
                            LIMIT 1
                            """,
                            (dashboard_name,),
                        )
                        row = cur.fetchone()
                        if row and row[0]:
                            return int(row[0])
        except Exception:
            pass

    target = Path(metadata_file)
    if target.exists():
        try:
            data = json.loads(target.read_text(encoding="utf-8"))
            if (
                isinstance(data, dict)
                and data.get("dashboard_id")
                and (not data.get("dashboard_name") or data.get("dashboard_name") == dashboard_name)
            ):
                return int(data["dashboard_id"])
        except Exception:
            pass
    return None


def persist_dashboard_metadata(
    metadata_file,
    dash_id,
    dash_name,
    total_cards,
    total_filters,
    refresh_seconds,
    pg_conn_kwargs=None,
    ro_user="metabase_ro",
):
    payload = {
        "dashboard_id": int(dash_id),
        "dashboard_name": dash_name,
        "total_cards": int(total_cards),
        "total_filters": int(total_filters),
        "refresh_seconds": int(refresh_seconds),
        "provisioning_status": "ready",
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    target = Path(metadata_file)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(target.parent),
            prefix=".dashboard_metadata_",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            json.dump(payload, tmp, indent=2)
            tmp.write("\n")
            tmp.flush()
            os.fsync(tmp.fileno())
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target)
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink()

    if pg_conn_kwargs and pg_conn_kwargs.get("password"):
        import psycopg2
        from psycopg2 import sql

        with psycopg2.connect(**pg_conn_kwargs) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS metabase_dashboard_metadata (
                        dashboard_name TEXT PRIMARY KEY,
                        dashboard_id INTEGER NOT NULL,
                        total_cards INTEGER NOT NULL,
                        total_filters INTEGER NOT NULL,
                        refresh_seconds INTEGER NOT NULL,
                        provisioning_status TEXT NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    """
                )
                cur.execute(
                    """
                    INSERT INTO metabase_dashboard_metadata
                        (dashboard_name, dashboard_id, total_cards, total_filters,
                         refresh_seconds, provisioning_status, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (dashboard_name) DO UPDATE SET
                        dashboard_id = EXCLUDED.dashboard_id,
                        total_cards = EXCLUDED.total_cards,
                        total_filters = EXCLUDED.total_filters,
                        refresh_seconds = EXCLUDED.refresh_seconds,
                        provisioning_status = EXCLUDED.provisioning_status,
                        updated_at = NOW();
                    """,
                    (
                        dash_name,
                        int(dash_id),
                        int(total_cards),
                        int(total_filters),
                        int(refresh_seconds),
                        "ready",
                    ),
                )
                if ro_user:
                    cur.execute(
                        sql.SQL("GRANT SELECT ON metabase_dashboard_metadata TO {}").format(
                            sql.Identifier(ro_user)
                        )
                    )
            conn.commit()


def wait_for_metabase_health(base_url, wait_seconds=0):
    deadline = time.monotonic() + max(0, int(wait_seconds))
    while True:
        try:
            health = api_request(base_url, "GET", "/api/health")
            if health.get("status") == "ok":
                return
        except Exception:
            pass
        if time.monotonic() >= deadline:
            raise SystemExit(
                f"Metabase at {base_url} is not healthy. Check `docker compose ps` and `docker compose logs metabase`."
            )
        time.sleep(3)


def verify_analytical_readiness(pg_conn_kwargs, ro_user, ro_password):
    if not pg_conn_kwargs or not pg_conn_kwargs.get("password"):
        return
    try:
        import psycopg2
    except ImportError:
        return

    required = ("weather_features_final", "weather_dashboard_latest", "city_risk_scores")
    with psycopg2.connect(**pg_conn_kwargs) as conn:
        with conn.cursor() as cur:
            for tbl in required:
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = 'public' AND table_name = %s
                    )
                    """,
                    (tbl,),
                )
                if not cur.fetchone()[0]:
                    raise SystemExit(
                        f"data_not_ready: required table '{tbl}' is missing. Trigger weather_master_pipeline_dag in Airflow first."
                    )
                cur.execute(f"SELECT COUNT(*) FROM {tbl}")
                if int(cur.fetchone()[0] or 0) <= 0:
                    raise SystemExit(
                        f"data_not_ready: required table '{tbl}' is empty. Trigger weather_master_pipeline_dag in Airflow first."
                    )

    ro_kwargs = dict(pg_conn_kwargs, user=ro_user, password=ro_password)
    with psycopg2.connect(**ro_kwargs) as ro_conn:
        with ro_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM weather_dashboard_latest")
            cur.fetchone()


def verify_dashboard_cards(base_url, token, dashcards):
    failed = []
    for dc in dashcards:
        card_id = dc["card_id"]
        res = api_request(base_url, "POST", f"/api/card/{card_id}/query", payload={}, token=token)
        if res.get("status") != "completed":
            failed.append((card_id, res.get("status"), res.get("error")))
    if failed:
        raise RuntimeError(f"Metabase card query verification failed: {failed[:3]}")


def main():
    parser = argparse.ArgumentParser(description="Provision India Environmental Intelligence Dashboard in Metabase")
    parser.add_argument("--wait-seconds", type=int, default=0, help="Seconds to wait for Metabase health")
    parser.add_argument("--skip-query-verify", action="store_true", help="Skip post-provisioning card query execution check")
    args = parser.parse_args()

    project_dir = Path(__file__).resolve().parents[1]
    load_dotenv(project_dir / ".env")

    base_url = os.environ.get("METABASE_URL", "http://127.0.0.1:3000").strip().rstrip("/")
    public_url = os.environ.get("METABASE_PUBLIC_URL", base_url).strip().rstrip("/")
    dashboard_name = os.environ.get("METABASE_DASHBOARD_NAME", DASHBOARD_NAME).strip() or DASHBOARD_NAME
    refresh_seconds = int(os.environ.get("METABASE_REFRESH_SECONDS", "300"))
    metadata_file = os.environ.get(
        "METABASE_METADATA_FILE",
        str(project_dir / "runtime" / "metabase" / "dashboard_metadata.json"),
    )

    email = os.environ.get("METABASE_EMAIL", "").strip()
    password = os.environ.get("METABASE_PASSWORD", "").strip()
    if not email or not password:
        raise SystemExit(
            "setup_required: Set METABASE_EMAIL and METABASE_PASSWORD in .env before running setup_metabase.py."
        )

    pg_user = os.environ.get("METABASE_ANALYTICS_USER", "metabase_ro").strip() or "metabase_ro"
    pg_password = os.environ.get("METABASE_ANALYTICS_PASSWORD", "").strip()
    if not pg_password:
        raise SystemExit(
            "Set METABASE_ANALYTICS_PASSWORD for the read-only Metabase account before running setup_metabase.py."
        )

    pg_conn_kwargs = None
    if os.environ.get("POSTGRES_USER") and os.environ.get("POSTGRES_PASSWORD"):
        pg_conn_kwargs = {
            "host": os.environ.get("POSTGRES_HOST", "127.0.0.1").strip(),
            "port": int(os.environ.get("POSTGRES_PORT", "5433")),
            "dbname": os.environ.get("POSTGRES_DB", "weather_pipeline_db").strip(),
            "user": os.environ["POSTGRES_USER"].strip(),
            "password": os.environ["POSTGRES_PASSWORD"].strip(),
        }

    wait_for_metabase_health(base_url, wait_seconds=args.wait_seconds)
    verify_analytical_readiness(pg_conn_kwargs, pg_user, pg_password)

    props = api_request(base_url, "GET", "/api/session/properties")
    if props.get("has-user-setup") is False:
        allow_auto_setup = os.environ.get("METABASE_ALLOW_INITIAL_SETUP", "false").strip().lower() in ("1", "true", "yes")
        setup_tok = props.get("setup-token")
        if allow_auto_setup and setup_tok and len(password) >= 12 and "change_me" not in password.lower():
            api_request(
                base_url,
                "POST",
                "/api/setup",
                payload={
                    "token": setup_tok,
                    "user": {"first_name": "Weather", "last_name": "Admin", "email": email, "password": password},
                    "prefs": {"site_name": "AeroPulse India BI", "allow_tracking": False},
                },
            )
        else:
            raise SystemExit(
                f"setup_required: Metabase initial administrator setup is not complete. Open {public_url} to create the admin user, then re-run provisioning."
            )

    session = api_request(
        base_url,
        "POST",
        "/api/session",
        payload={"username": email, "password": password},
    )
    token = session["id"]
    try:
        api_request(base_url, "PUT", "/api/setting/report-timezone", payload={"value": "Asia/Kolkata"}, token=token)
    except Exception as exc:
        print(f"Note: could not set report-timezone via API ({exc}); set Asia/Kolkata in Admin -> Settings.")

    db_id = ensure_database(base_url, token, pg_user, pg_password)
    optional_tables = {"weather_7d_forecast", "city_pm25_forecasts", "city_environmental_anomalies"}
    field_ids = None
    available_tables = set()
    for attempt in range(5):
        try:
            field_ids, available_tables = lookup_metadata_index(base_url, token, db_id)
            if not optional_tables.issubset(available_tables) and attempt < 2:
                time.sleep(3)
                api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)
                continue
            break
        except RuntimeError:
            if attempt == 4:
                raise
            time.sleep(2)
            api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)

    all_cards = api_request(base_url, "GET", "/api/card", token=token)
    existing_cards = {card["name"]: card for card in all_cards if not card.get("archived")}

    dashboards = api_request(base_url, "GET", "/api/dashboard", token=token)
    preferred_id = read_preferred_dashboard_id(metadata_file, dashboard_name, pg_conn_kwargs=pg_conn_kwargs)
    existing_dash, match_count = select_dashboard(dashboards, dashboard_name, preferred_id=preferred_id)
    if match_count > 1:
        print(
            f"WARNING: Found {match_count} active dashboards named '{dashboard_name}'. "
            f"Selected dashboard id={existing_dash['id']}; archive extra duplicates manually in Metabase UI."
        )
    params = dashboard_parameters()
    if existing_dash:
        dash_id = existing_dash["id"]
        dash_action = "Updated"
    else:
        dashboard = api_request(
            base_url,
            "POST",
            "/api/dashboard",
            payload={
                "name": dashboard_name,
                "description": "India Weather and Air Quality Intelligence Pipeline — KPIs, 12 analytical charts, and Data Quality monitoring",
                "parameters": params,
            },
            token=token,
        )
        dash_id = dashboard["id"]
        dash_action = "Created"

    specs = card_definitions(db_id, field_ids, available_tables=available_tables)
    skipped_optional = [
        c["name"]
        for c in card_definitions(db_id, field_ids, available_tables=None)
        if c.get("optional_table") and c["optional_table"] not in available_tables
    ]
    if skipped_optional:
        print(f"Skipped optional analytics cards (tables not yet populated): {', '.join(skipped_optional)}")

    dashcards = []
    for idx, spec in enumerate(specs, start=1):
        saved_card = upsert_card(base_url, token, existing_cards, spec)
        pos = spec["pos"]
        mappings = [
            {**m, "card_id": saved_card["id"]}
            for m in spec.get("parameter_mappings", [])
        ]
        dashcards.append(
            {
                "id": -idx,
                "card_id": saved_card["id"],
                "row": pos["row"],
                "col": pos["col"],
                "size_x": pos["size_x"],
                "size_y": pos["size_y"],
                "parameter_mappings": mappings,
            }
        )

    api_request(
        base_url,
        "PUT",
        f"/api/dashboard/{dash_id}",
        payload={"name": dashboard_name, "parameters": params, "dashcards": dashcards, "auto_apply_filters": True},
        token=token,
    )
    if not args.skip_query_verify:
        verify_dashboard_cards(base_url, token, dashcards)

    persist_dashboard_metadata(
        metadata_file=metadata_file,
        dash_id=dash_id,
        dash_name=dashboard_name,
        total_cards=len(dashcards),
        total_filters=len(params),
        refresh_seconds=refresh_seconds,
        pg_conn_kwargs=pg_conn_kwargs,
        ro_user=pg_user,
    )
    print(f"{dash_action} Metabase dashboard '{dashboard_name}' ({len(dashcards)} cards) at {public_url}/dashboard/{dash_id}#refresh={refresh_seconds}")


if __name__ == "__main__":
    main()
