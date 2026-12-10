"""Optional helper: idempotently provision 'India Weather and Air Quality Daily' via the Metabase API."""
import json
import os
from pathlib import Path
import urllib.error
import urllib.request


REQUIRED_FIELDS = (
    ("weather_features_final", "city"),
    ("weather_features_final", "date"),
    ("weather_dashboard_latest", "city"),
    ("city_risk_scores", "city"),
    ("weather_live_readings", "city"),
    ("city_score_history", "city"),
    ("city_score_history", "run_date"),
)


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


def lookup_field_ids(base_url, token, db_id):
    metadata = api_request(base_url, "GET", f"/api/database/{db_id}/metadata", token=token)
    index = {}
    for table in metadata.get("tables", []):
        table_name = table.get("name")
        for field in table.get("fields", []):
            index[(table_name, field.get("name"))] = field["id"]

    field_ids = {}
    for table_name, col_name in REQUIRED_FIELDS:
        field_id = index.get((table_name, col_name))
        if field_id is None:
            raise RuntimeError(
                f"Field not found in Metabase metadata for table '{table_name}', column '{col_name}'. "
                "Ensure the pipeline has run and sync the database schema."
            )
        field_ids[(table_name, col_name)] = field_id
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


def card_definitions(db_id, field_ids):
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
                        "city": build_field_filter_tag(
                            "city-latest",
                            "city",
                            "City",
                            field_ids[("weather_dashboard_latest", "city")],
                            "string/=",
                        )
                    },
                },
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 8, "size_x": 10, "size_y": 6},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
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
                        "city": build_field_filter_tag(
                            "city-aqi",
                            "city",
                            "City",
                            field_ids[("weather_features_final", "city")],
                            "string/=",
                        ),
                        "date_range": build_field_filter_tag(
                            "date-aqi",
                            "date_range",
                            "Date range",
                            field_ids[("weather_features_final", "date")],
                            "date/all-options",
                        ),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["date", "city"],
                "graph.metrics": ["aqi_max"],
            },
            "pos": {"row": 6, "col": 0, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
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
                        "city": build_field_filter_tag(
                            "city-breakdown",
                            "city",
                            "City",
                            field_ids[("city_risk_scores", "city")],
                            "string/=",
                        )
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
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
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
                        "city": build_field_filter_tag(
                            "city-live",
                            "city",
                            "City",
                            field_ids[("weather_live_readings", "city")],
                            "string/=",
                        )
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["observed_at", "city"],
                "graph.metrics": ["temperature_2m"],
            },
            "pos": {"row": 13, "col": 0, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]}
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
                        "city": build_field_filter_tag(
                            "city-history",
                            "city",
                            "City",
                            field_ids[("city_score_history", "city")],
                            "string/=",
                        ),
                        "date_range": build_field_filter_tag(
                            "date-history",
                            "date_range",
                            "Date range",
                            field_ids[("city_score_history", "run_date")],
                            "date/all-options",
                        ),
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["run_date", "city"],
                "graph.metrics": ["risk_score"],
            },
            "pos": {"row": 13, "col": 9, "size_x": 9, "size_y": 7},
            "parameter_mappings": [
                {"parameter_id": "city-param", "target": ["dimension", ["template-tag", "city"]]},
                {"parameter_id": "date-param", "target": ["dimension", ["template-tag", "date_range"]]},
            ],
        },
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
    field_ids = lookup_field_ids(base_url, token, db_id)

    all_cards = api_request(base_url, "GET", "/api/card", token=token)
    existing_cards = {card["name"]: card for card in all_cards if not card.get("archived")}

    dashboards = api_request(base_url, "GET", "/api/dashboard", token=token)
    existing_dash = next(
        (d for d in dashboards if d.get("name") == "India Weather and Air Quality Daily"),
        None,
    )
    dashboard_params = [
        {"id": "city-param", "name": "City", "slug": "city", "type": "string/="},
        {"id": "date-param", "name": "Date range", "slug": "date_range", "type": "date/all-options"},
    ]
    if existing_dash:
        dash_id = existing_dash["id"]
        dash_action = "Updated"
    else:
        dashboard = api_request(
            base_url,
            "POST",
            "/api/dashboard",
            payload={
                "name": "India Weather and Air Quality Daily",
                "description": "Daily batch and 15-minute live weather & AQI analytics for 8 Indian cities",
                "parameters": dashboard_params,
            },
            token=token,
        )
        dash_id = dashboard["id"]
        dash_action = "Created"

    dashcards = []
    for idx, spec in enumerate(card_definitions(db_id, field_ids), start=1):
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
        payload={"parameters": dashboard_params, "dashcards": dashcards},
        token=token,
    )
    print(f"{dash_action} Metabase dashboard 'India Weather and Air Quality Daily' at {base_url}/dashboard/{dash_id}")


if __name__ == "__main__":
    main()
