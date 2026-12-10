"""Provision the 'Banking Stocks Daily' dashboard and cards via the Metabase API."""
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
        if db.get("name") == "Banking Stocks DB" or db.get("details", {}).get("dbname") == "stock_pipeline_db":
            db_id = db["id"]
            api_request(base_url, "POST", f"/api/database/{db_id}/sync_schema", token=token)
            return db_id

    created = api_request(
        base_url,
        "POST",
        "/api/database",
        payload={
            "name": "Banking Stocks DB",
            "engine": "postgres",
            "details": {
                "host": "postgres",
                "port": 5432,
                "dbname": "stock_pipeline_db",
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
            "name": "Top picks",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT symbol, final_score, close, rsi, pe_ratio\n"
                        "FROM banking_dashboard_top_picks\n"
                        "ORDER BY final_score DESC, symbol;"
                    )
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["symbol"],
                "graph.metrics": ["final_score"],
            },
            "pos": {"row": 0, "col": 0, "size_x": 8, "size_y": 6},
        },
        {
            "name": "Latest snapshot",
            "display": "table",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT symbol, close, rsi, macd, volatility_20d, pe_ratio, final_score\n"
                        "FROM banking_dashboard_latest\n"
                        "ORDER BY final_score DESC, symbol;"
                    )
                },
            },
            "visualization_settings": {},
            "pos": {"row": 0, "col": 8, "size_x": 10, "size_y": 6},
        },
        {
            "name": "Price trend (% change)",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "WITH base AS (\n"
                        "  SELECT date, symbol, close,\n"
                        "         FIRST_VALUE(close) OVER (PARTITION BY symbol ORDER BY date) AS start_close\n"
                        "  FROM banking_features_final\n"
                        "  WHERE 1=1 [[AND {{symbol}}]]\n"
                        ")\n"
                        "SELECT date, symbol,\n"
                        "       ROUND(((close - start_close) / NULLIF(start_close, 0) * 100)::numeric, 2) AS pct_change\n"
                        "FROM base\n"
                        "ORDER BY date, symbol;"
                    ),
                    "template-tags": {
                        "symbol": {
                            "id": "symbol-filter-daily",
                            "name": "symbol",
                            "display-name": "Symbol",
                            "type": "text",
                            "required": False,
                        }
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["date", "symbol"],
                "graph.metrics": ["pct_change"],
            },
            "pos": {"row": 6, "col": 0, "size_x": 9, "size_y": 7},
        },
        {
            "name": "Score breakdown",
            "display": "bar",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT symbol, trend_score, momentum_score, volume_score,\n"
                        "       valuation_score, risk_score, pullback_score\n"
                        "FROM banking_stock_scores\n"
                        "ORDER BY final_score DESC, symbol;"
                    )
                },
            },
            "visualization_settings": {
                "stackable.stack_type": "stacked",
                "graph.dimensions": ["symbol"],
                "graph.metrics": [
                    "trend_score",
                    "momentum_score",
                    "volume_score",
                    "valuation_score",
                    "risk_score",
                    "pullback_score",
                ],
            },
            "pos": {"row": 6, "col": 9, "size_x": 9, "size_y": 7},
        },
        {
            "name": "Live price (% change)",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "WITH base AS (\n"
                        "  SELECT timestamp, symbol, price,\n"
                        "         FIRST_VALUE(price) OVER (PARTITION BY symbol ORDER BY timestamp) AS start_price\n"
                        "  FROM banking_live_prices\n"
                        "  WHERE timestamp >= NOW() - INTERVAL '1 day' [[AND {{symbol}}]]\n"
                        ")\n"
                        "SELECT timestamp, symbol,\n"
                        "       ROUND(((price - start_price) / NULLIF(start_price, 0) * 100)::numeric, 2) AS pct_change\n"
                        "FROM base\n"
                        "ORDER BY timestamp, symbol;"
                    ),
                    "template-tags": {
                        "symbol": {
                            "id": "symbol-filter-live",
                            "name": "symbol",
                            "display-name": "Symbol",
                            "type": "text",
                            "required": False,
                        }
                    },
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["timestamp", "symbol"],
                "graph.metrics": ["pct_change"],
            },
            "pos": {"row": 13, "col": 0, "size_x": 9, "size_y": 7},
        },
        {
            "name": "Score history",
            "display": "line",
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {
                    "query": (
                        "SELECT run_date, symbol, final_score\n"
                        "FROM banking_score_history\n"
                        "ORDER BY run_date, symbol;"
                    )
                },
            },
            "visualization_settings": {
                "graph.dimensions": ["run_date", "symbol"],
                "graph.metrics": ["final_score"],
            },
            "pos": {"row": 13, "col": 9, "size_x": 9, "size_y": 7},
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

    dashboard = api_request(
        base_url,
        "POST",
        "/api/dashboard",
        payload={
            "name": "Banking Stocks Daily",
            "description": "Daily and 5-minute NSE banking stock analytics",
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
        dashcards.append(
            {
                "id": -idx,
                "card_id": created_card["id"],
                "row": pos["row"],
                "col": pos["col"],
                "size_x": pos["size_x"],
                "size_y": pos["size_y"],
            }
        )

    api_request(
        base_url,
        "PUT",
        f"/api/dashboard/{dash_id}",
        payload={"dashcards": dashcards},
        token=token,
    )
    print(f"Created Metabase dashboard 'Banking Stocks Daily' at {base_url}/dashboard/{dash_id}")


if __name__ == "__main__":
    main()
