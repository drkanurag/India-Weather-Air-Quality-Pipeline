# Banking Stock Pipeline

An end-to-end daily and intraday analytics pipeline for major Indian banking stocks (NSE), built with **Yahoo Finance (`yfinance`)**, **Apache Airflow**, **PostgreSQL**, **CSV snapshots**, and **Metabase**.

![Banking Stocks Daily Dashboard](banking-stocks-dashboard.png)

## Overview

The pipeline tracks 8 NSE-listed banking stocks (`HDFCBANK.NS`, `ICICIBANK.NS`, `SBIN.NS`, `AXISBANK.NS`, `KOTAKBANK.NS`, `INDUSINDBK.NS`, `BANKBARODA.NS`, `PNB.NS`) and runs two complementary workflows:

1. **Daily Batch Pipeline (`banking_master_pipeline_dag`)**: Orchestrates ingestion, feature engineering, and 0–9 stock scoring every weekday morning before market open.
2. **Intraday Micro-Batch (`banking_live_dag`)**: Polls 5-minute price bars from Yahoo Finance during Indian market hours and upserts them into PostgreSQL.

> **Note:** Yahoo Finance does not provide a push-based streaming feed; `banking_live_dag` is a scheduled 5-minute micro-batch that upserts on `(timestamp, symbol)` to avoid duplicate bars.

## Architecture & Project Structure

```text
banking-pipeline-simple/
├── dags/
│   ├── banking_master_pipeline_dag.py      # Orchestrates ingestion -> features -> scoring
│   ├── banking_stock_ingestion_dag.py      # Fetches 365d OHLCV + fundamentals
│   ├── banking_feature_engineering_dag.py  # Computes technical indicators & trend flags
│   ├── banking_scoring_dag.py              # Scores stocks (0–9) & builds dashboard tables
│   ├── banking_live_dag.py                 # Polls 5-minute intraday bars
│   ├── pipeline_utils.py                   # Shared indicators, scoring, & Postgres helpers
│   └── file_store.py                       # Saves CSV snapshots to ./data
├── initdb/
│   └── 01_create_databases.sql             # Creates stock_pipeline_db and metabase DBs
├── tests/
│   └── test_pipeline.py                    # Unit tests for utils & Airflow DAG structure
├── data/                                   # Exported CSV snapshots by stage
├── plugins/                                # Airflow plugins directory
├── Dockerfile                              # apache/airflow:2.9.2 + yfinance
├── docker-compose.yml                      # Postgres, Airflow (init/webserver/scheduler), Metabase
├── .env.example                            # Sample environment variables
└── banking-stocks-dashboard.png            # Reference Metabase dashboard screenshot
```

### Services (`docker-compose.yml`)

| Service | Image / Build | Port | Purpose |
|---|---|---|---|
| `postgres` | `postgres:15-alpine` | `5432` | Stores Airflow metadata, `stock_pipeline_db`, and `metabase` DB |
| `airflow-init` | `banking-airflow-simple:2.9.2` | — | Runs `airflow db migrate` and creates the `admin` user |
| `airflow-webserver` | `banking-airflow-simple:2.9.2` | `8081` | Airflow Web UI (`8081:8080` to avoid port `8080` conflicts) |
| `airflow-scheduler` | `banking-airflow-simple:2.9.2` | — | Schedules and executes DAGs using `LocalExecutor` |
| `metabase` | `metabase/metabase:latest` | `3000` | BI dashboard connected to `stock_pipeline_db` |

## Pipeline DAGs

| DAG ID | Schedule | Tasks | PostgreSQL Tables | CSV Exports (`data/`) |
|---|---|---|---|---|
| `banking_master_pipeline_dag` | Weekdays `00:30 UTC` (`06:00 IST`) | `trigger_ingestion` → `trigger_features` → `trigger_scoring` | — | — |
| `banking_ingestion_dag` | Triggered by master | `fetch_daily_prices` → `fetch_fundamentals` → `load_to_postgres` | `banking_raw_prices`, `banking_fundamentals` | `raw/`, `fundamentals/` |
| `banking_features_dag` | Triggered by master | `compute_indicators` → `join_fundamentals` → `add_trend_flags` → `load_and_export` | `banking_indicators`, `banking_features_final` | `features/` |
| `banking_scoring_dag` | Triggered by master | `score_latest_rows` → `build_latest_snapshot` → `build_top_picks` → `load_and_export` | `banking_stock_scores`, `banking_dashboard_latest`, `banking_dashboard_top_picks` | `scores/`, `dashboard/` |
| `banking_live_dag` | Every 5 min, weekdays `04:00–09:55 UTC` | `fetch_5min_bars` → `append_to_postgres` → `export_live_csv` | `staging.banking_live_staging`, `banking_live_prices` | `live/` |

### Feature Engineering & Scoring

- **Technical Indicators** (`dags/pipeline_utils.py`): Daily `%` change, 20-day & 30-day moving averages (`ma20`, `ma30`), 14-day `rsi`, `macd` (`EMA12 - EMA26`), 20-day `volatility_20d`, 30-day `drawdown_pct`, and 20-day `volume_spike_ratio`.
- **Boolean Flags**:
  - `trend_signal`: `1` if `ma20 > ma30` else `0`
  - `momentum_flag`: `1` if `rsi > 45 AND macd > 0` else `0`
  - `volume_flag`: `1` if `volume_spike_ratio > 1.5` else `0`
- **Stock Score (`0–9` points)**:
  - Trend (`trend_signal == 1`): **+2**
  - Momentum (`momentum_flag == 1`): **+2**
  - Volume spike (`volume_flag == 1`): **+1**
  - Valuation (`pe_ratio < 12`: **+2**; `12 <= pe_ratio <= 20`: **+1**; missing or `> 20`: **0**)
  - Risk (`beta < 0.5`: **+1**; missing or `>= 0.5`: **0**)
  - Pullback (`drawdown_pct < -5.0%`): **+1**

## How to Run

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose)
- Internet access (to pull container images and fetch data from Yahoo Finance)

### 1. Configure Environment Variables

From inside `banking-pipeline-simple/`, copy `.env.example` to `.env`:

```powershell
Copy-Item .env.example .env
```

```bash
# On macOS / Linux
cp .env.example .env
```

Default values in `.env.example`:
- `POSTGRES_USER=airflow`
- `POSTGRES_PASSWORD=airflow`
- `AIRFLOW_ADMIN_PASSWORD=admin`
- `AIRFLOW_FERNET_KEY=...`

### 2. Start the Stack

```powershell
docker compose up --build -d
docker compose ps
```

Wait until `postgres` is healthy, `airflow-init` exits `0`, and `airflow-webserver`, `airflow-scheduler`, and `metabase` are running.

### 3. Run the Pipelines in Airflow

1. Open Airflow at **http://localhost:8081**.
2. Log in with username `admin` and password `admin` (or your `AIRFLOW_ADMIN_PASSWORD` in `.env`).
3. Unpause all five DAGs (`banking_master_pipeline_dag`, `banking_ingestion_dag`, `banking_features_dag`, `banking_scoring_dag`, `banking_live_dag`).
4. Trigger `banking_master_pipeline_dag` and wait for `trigger_ingestion`, `trigger_features`, and `trigger_scoring` to complete.
5. Trigger `banking_live_dag` once manually to populate `banking_live_prices` and `data/live/` even outside market hours.
   *(Note: Yahoo Finance may return the latest trading day's 5-minute bars outside market hours. Empty responses fail the task and retry once after 5 minutes.)*
6. Verify CSV snapshots under `data/raw/`, `data/fundamentals/`, `data/features/`, `data/scores/`, `data/dashboard/`, and `data/live/`.

The Airflow PostgreSQL connection `stock_pipeline_postgres` is automatically configured via `AIRFLOW_CONN_STOCK_PIPELINE_POSTGRES` in `docker-compose.yml`.

## Metabase Dashboard Setup

After the first successful master run:

1. Open Metabase at **http://localhost:3000** and complete the initial admin setup.
2. Add a PostgreSQL database connection:
   - **Host**: `postgres`
   - **Port**: `5432`
   - **Database**: `stock_pipeline_db`
   - **Username / Password**: `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` (default `airflow` / `airflow`)
3. Sync the database schema, then create a dashboard named **Banking Stocks Daily** with these five cards:

| Card | Visualization | Table & Fields |
|---|---|---|
| Top picks | Bar | `banking_dashboard_top_picks`: `symbol` by `final_score` |
| Latest snapshot | Table | `banking_dashboard_latest`: `symbol`, `close`, `rsi`, `macd`, `pe_ratio`, `final_score` |
| Price trend | Line | `banking_features_final`: `date` and `close`, series by `symbol` |
| Score breakdown | Stacked bar | `banking_stock_scores`: score components by `symbol` |
| Live price | Line | `banking_live_prices`: `timestamp` and `price`, series by `symbol` |

Enable 1-minute dashboard auto-refresh for the live price card during market hours.

## Running Tests

Unit tests in `tests/test_pipeline.py` validate `pipeline_utils.py` (ticker list, `yfinance` normalization, indicator calculations, 0–9 scoring rules, record serialization) and Airflow `DagBag` structure/dependencies.

In an environment with the Python dependencies (`apache-airflow`, `pandas`, `numpy`, `psycopg2`, `yfinance`) installed, run:

```powershell
python -m unittest discover -s tests
```

## Stop & Clean Up

Stop containers while preserving PostgreSQL data:

```powershell
docker compose down
```

Stop containers and delete the `postgres-data` volume (resets all databases):

```powershell
docker compose down -v
```
