"""Optional helper: provision the 'India Weather and Air Quality Daily' dashboard via the Metabase API."""
import json
import os
from pathlib import Path
import urllib.error
import urllib.request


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
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Metabase API {method} {path} failed ({exc.code}): {detail}") from exc


def ensure_database(base_url, token, pg_user, pg_password):
    dbs = api_request(base_url, "GET", "/api/database", token=token).get("data", [])
    for db in dbs:
        if db.get("name") == "Weather Pipeline DB" or db.get("details", {}).get("dbname") == "weather_pipeline_db":
            db_id = db["id"]
            api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)
            return db_id

    created = api_request(
        base_url,
        "POST",
        "/api/database",
        payload={
            "name": "Weather Pipeline DB",
            "engine": "postgres",
            "details": {
                "host": "postgres",
                "port": 5432,
                "dbname": "weather_pipeline_db",
                "user": pg_user,
                "password": pg_password,
                "ssl": False,
            },
            "auto_run_queries": True,
        },
        token=token,
    )
    db_id = created["id"]
    api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)
    return db_id


def card_definitions(db_id):
    return [
        {
            "name": "Highest-risk cities",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, risk_score, aqi_max, aqi_category, apparent_temp_max, rain_sum_mm\n"
                        "FROM weather_dashboard_top_risk_cities\n"
                        "ORDER BY risk_score DESC, city;"
                    )
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["city"],
                "graph.metrics": ["risk_score"],
            },
            "pos": {"row": 0, "col": 0, "size_x": 8, "size_y": 6},
            "parameter_mappings": [],
        },
        {
            "name": "Latest snapshot",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, temp_mean, apparent_temp_max, rain_sum_mm,\n"
                        "       pm25_mean, aqi_max, aqi_category, risk_score\n"
                        "FROM weather_dashboard_latest\n"
                        "WHERE 1=1 [[AND {{city}}]]\n"
                        "ORDER BY risk_score DESC, city;"
                    ),
                    "template-tags": {
                        "city": {
                            "id": "city-latest",
                            "name": "city",
                            "display-name": "City",
                            "type": "text",
                            "required": False,
                        }
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 8, "size_x": 10, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["variable", ["template-tag", "city"]]}
            ],
        },
        {
            "name": "AQI trend",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT date, city, aqi_max\n"
                        "FROM weather_features_final\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]]\n"
                        "ORDER BY date, city;"
                    ),
                    "template-tags": {
                        "city": {
                            "id": "city-aqi",
                            "name": "city",
                            "display-name": "City",
                            "type": "text",
                            "required": False,
                        },
                        "date_range": {
                            "id": "date-aqi",
                            "name": "date_range",
                            "display-name": "Date range",
                            "type": "date",
                            "required": False,
                        },
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["date", "city"],
                "graph.metrics": ["aqi_max"],
            },
            "pos": {"row": 6, "col": 0, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["variable", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["variable", ["template-tag", "date_range"]]},
            ],
        },
        {
            "name": "Risk score breakdown",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT city, aqi_points, pm25_trend_points, heat_points,\n"
                        "       rain_points, humidity_points\n"
                        "FROM city_risk_scores\n"
                        "WHERE 1=1 [[AND {{city}}]]\n"
                        "ORDER BY risk_score DESC, city;"
                    ),
                    "template-tags": {
                        "city": {
                            "id": "city-breakdown",
                            "name": "city",
                            "display-name": "City",
                            "type": "text",
                            "required": False,
                        }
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
            },
            "pos": {"row": 6, "col": 9, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["variable", ["template-tag", "city"]]}
            ],
        },
        {
            "name": "Live temperature",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT observed_at, city, temperature_2m\n"
                        "FROM weather_live_readings\n"
                        "WHERE observed_at >= NOW() - INTERVAL '24 hours'\n"
                        "  [[AND {{city}}]]\n"
                        "ORDER BY observed_at, city;"
                    ),
                    "template-tags": {
                        "city": {
                            "id": "city-live",
                            "name": "city",
                            "display-name": "City",
                            "type": "text",
                            "required": False,
                        }
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["observed_at", "city"],
                "graph.metrics": ["temperature_2m"],
            },
            "pos": {"row": 13, "col": 0, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["variable", ["template-tag", "city"]]}
            ],
        },
        {
            "name": "Risk score history",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT run_date, city, risk_score\n"
                        "FROM city_score_history\n"
                        "WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]]\n"
                        "ORDER BY run_date, city;"
                    ),
                    "template-tags": {
                        "city": {
                            "id": "city-history",
                            "name": "city",
                            "display-name": "City",
                            "type": "text",
                            "required": False,
                        },
                        "date_range": {
                            "id": "date-history",
                            "name": "date_range",
                            "display-name": "Date range",
                            "type": "date",
                            "required": False,
                        },
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["run_date", "city"],
                "graph.metrics": ["risk_score"],
            },
            "pos": {"row": 13, "col": 9, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["variable", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["variable", ["template-tag", "date_range"]]},
            ],
        },
    ]


def main():
    project_dir = Path(__file__).resolve().parents[1]
    load_dotenv(project_dir / ".env")

    base_url = os.environ.get("METABASE_URL", "http://localhost:3000")
    email = os.environ.get("METABASE_EMAIL")
    password = os.environ.get("METABASE_PASSWORD")
    if not email or not password:
        raise SystemExit("Set METABASE_EMAIL and METABASE_PASSWORD before running this script.")

    pg_user = os.environ.get("POSTGRES_USER", "airflow")
    pg_password = os.environ.get("POSTGRES_PASSWORD", "airflow")

    session = api_request(
        base_url,
        "POST",
        "/api/session",
        payload={"username": email, "password": password},
    )
    token = session["id"]
    db_id = ensure_database(base_url, token, pg_user, pg_password)

    dashboards = api_request(base_url, "GET", "/api/dashboard", token=token)
    existing = next(
        (d for d in dashboards if d.get("name") == "India Weather and Air Quality Daily"),
        None,
    )
    if existing:
        dash_id = existing["id"]
    else:
        dashboard = api_request(
            base_url,
            "POST",
            "/api/dashboard",
            payload={
                "name": "India Weather and Air Quality Daily",
                "description": "Daily batch and 15-minute live weather & AQI analytics for 8 Indian cities",
                "parameters": [
                    {"id": "city-param", "name": "City", "slug": "city", "type": "string/="},
                    {"id": "date-param", "name": "Date range", "slug": "date_range", "type": "date/all-options"},
                ],
            },
            token=token,
        )
        dash_id = dashboard["id"]

    dashcards = []
    for idx, spec in enumerate(card_definitions(db_id), start=1):
        created_card = api_request(
            base_url,
            "POST",
            "/api/card",
            payload={
                "name": spec["name"],
                "display": spec["display"],
                "dataset_query": spec["dataset_query"],
                "visualization_settings": spec["visualization_settings"],
            },
            token=token,
        )
        pos = spec["pos"]
        mappings = [
            {**m, "card_id": created_card["id"]}
            for m in spec.get("parameter_mappings", [])
        ]
        dashcards.append(
            {
                "id": -idx,
                "card_id": created_card["id"],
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
        payload={"dashcards": dashcards},
        token=token,
    )
    print(f"Created Metabase dashboard 'India Weather and Air Quality Daily' at {base_url}/dashboard/{dash_id}")


if __name__ == "__main__":
    main()
