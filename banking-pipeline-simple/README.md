# Banking Stock Pipeline

An end-to-end daily and intraday analytics pipeline for major Indian banking stocks (NSE), built with **Yahoo Finance (`yfinance`)**, **Apache Airflow**, **PostgreSQL**, **CSV snapshots**, and **Metabase**.

![Banking Stocks Daily Dashboard](banking-stocks-dashboard.png)

## Overview

The pipeline tracks 8 NSE-listed banking stocks (`HDFCBANK.NS`, `ICICIBANK.NS`, `SBIN.NS`, `AXISBANK.NS`, `KOTAKBANK.NS`, `INDUSINDBK.NS`, `BANKBARODA.NS`, `PNB.NS`) and runs two complementary workflows:

1. **Daily Batch Pipeline (`banking_master_pipeline_dag`)**: Orchestrates parallel ingestion, feature engineering, 0–9 stock scoring, and historical score tracking every weekday morning before market open.
2. **Intraday Micro-Batch (`banking_live_dag`)**: Polls 5-minute price bars from Yahoo Finance during NSE market hours (`09:15–15:30 IST`), upserts them into PostgreSQL, and enforces a 30-day retention window.

> **Notes on Data Behavior:**
> - Yahoo Finance does not provide a push-based streaming feed; `banking_live_dag` is a scheduled 5-minute micro-batch that upserts on `(timestamp, symbol)` to avoid duplicate bars.
> - `banking_fundamentals` stores **today's** snapshot (`pe_ratio`, `market_cap`, `beta`, `eps`) from Yahoo Finance and is joined onto all historical rows in `banking_features_final`.
> - `rsi` uses a **14-day simple moving average (SMA)** of gains and losses (with flat 14-day windows set to `50.0`), rather than Wilder's exponential smoothing.
> - `volatility_20d` is the **20-day rolling standard deviation** of daily percentage returns (`price_change_pct`).

## Architecture & Project Structure

```text
banking-pipeline-simple/
├── dags/
│   ├── banking_master_pipeline_dag.py      # Orchestrates ingestion -> features -> scoring
│   ├── banking_stock_ingestion_dag.py      # Parallel fetch of 365d OHLCV + fundamentals
│   ├── banking_feature_engineering_dag.py  # Computes technical indicators & trend flags
│   ├── banking_scoring_dag.py              # Scores stocks (0–9), updates history & dashboard tables
│   ├── banking_live_dag.py                 # Polls 5-minute intraday bars (with 30d retention)
│   ├── pipeline_utils.py                   # Shared indicators, scoring, & atomic Postgres helpers
│   └── file_store.py                       # Saves CSV snapshots to ./data
├── initdb/
│   └── 01_create_databases.sql             # Creates stock_pipeline_db and metabase DBs
├── scripts/
│   └── setup_metabase.py                   # Reproducibly creates Metabase DB & 6 dashboard cards
├── tests/
│   └── test_pipeline.py                    # Unit tests for utils & Airflow DAG structure
├── data/                                   # Exported CSV snapshots by stage
├── logs/                                   # Airflow task logs (.gitkeep tracked)
├── plugins/                                # Airflow plugins directory
├── Dockerfile                              # apache/airflow:2.9.2 + yfinance==0.2.54
├── docker-compose.yml                      # Postgres, Airflow (init/webserver/scheduler), Metabase
├── .env.example                            # Sample environment variables
└── banking-stocks-dashboard.png            # Reference Metabase dashboard screenshot
```

### Services (`docker-compose.yml`)

| Service | Image / Build | Host Port | Purpose |
|---|---|---|---|
| `postgres` | `postgres:15-alpine` | `5433` (`-> 5432`) | Stores Airflow metadata, `stock_pipeline_db`, and `metabase` DB |
| `airflow-init` | `banking-airflow-simple:2.9.2` | — | Runs `airflow db migrate` and creates the `admin` user |
| `airflow-webserver` | `banking-airflow-simple:2.9.2` | `8081` (`-> 8080`) | Airflow Web UI (`DAGS_ARE_PAUSED_AT_CREATION=false`) |
| `airflow-scheduler` | `banking-airflow-simple:2.9.2` | — | Schedules and executes DAGs using `LocalExecutor` |
| `metabase` | `metabase/metabase:v0.50.32` | `3000` (`-> 3000`) | BI dashboard (`MB_REPORT_TIMEZONE=Asia/Kolkata`) |

## Pipeline DAGs

| DAG ID | Schedule | Tasks | PostgreSQL Tables | CSV Exports (`data/`) |
|---|---|---|---|---|
| `banking_master_pipeline_dag` | Weekdays `00:30 UTC` (`06:00 IST`) | `trigger_ingestion` → `trigger_features` → `trigger_scoring` (`15m` timeout each) | — | — |
| `banking_ingestion_dag` | Triggered by master | `[fetch_daily_prices, fetch_fundamentals]` → `load_to_postgres` | `banking_raw_prices`, `banking_fundamentals` | `raw/`, `fundamentals/` |
| `banking_features_dag` | Triggered by master | `compute_indicators` → `join_fundamentals` → `add_trend_flags` → `load_and_export` | `banking_indicators`, `banking_features_final` | `features/` |
| `banking_scoring_dag` | Triggered by master | `score_latest_rows` → `build_latest_snapshot` → `build_top_picks` → `load_and_export` | `banking_stock_scores`, `banking_score_history`, `banking_dashboard_latest`, `banking_dashboard_top_picks` (`LIMIT 5`) | `scores/`, `dashboard/` |
| `banking_live_dag` | Every 5 min, weekdays `03:00–09:55 UTC` (skips outside `09:15–15:30 IST` & on NSE holidays) | `fetch_5min_bars` → `append_to_postgres` → `export_live_csv` | `staging.banking_live_staging`, `banking_live_prices` (30-day retention) | `live/` |

> **Atomic Table Refreshes:** Production tables use `CREATE TABLE IF NOT EXISTS ...; TRUNCATE TABLE ...; INSERT INTO ...` inside a single PostgreSQL transaction instead of `DROP`/`CREATE`, preventing schema-sync races with Metabase.

### Feature Engineering & Scoring

- **Technical Indicators** (`dags/pipeline_utils.py`): Daily `%` change, 20-day & 30-day moving averages (`ma20`, `ma30`), 14-day SMA `rsi`, `macd` (`EMA12 - EMA26`), 20-day return std `volatility_20d`, 30-day `drawdown_pct`, and 20-day `volume_spike_ratio`.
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

## Data Dictionary

| Table | Primary Key | Key Columns |
|---|---|---|
| `banking_raw_prices` | `(date, symbol)` | `open`, `high`, `low`, `close`, `volume` (365-day daily OHLCV) |
| `banking_fundamentals` | `symbol` | `pe_ratio`, `market_cap`, `beta`, `eps` (latest snapshot) |
| `banking_indicators` | `(date, symbol)` | `price_change_pct`, `ma20`, `ma30`, `rsi`, `macd`, `volatility_20d`, `drawdown_pct`, `volume_spike_ratio` |
| `banking_features_final` | `(date, symbol)` | Indicators + fundamentals + `trend_signal`, `momentum_flag`, `volume_flag` |
| `banking_stock_scores` | `symbol` | `final_score` (0–9), `trend_score`, `momentum_score`, `volume_score`, `valuation_score`, `risk_score`, `pullback_score`, `pe_ratio`, `beta`, `close` |
| `banking_score_history` | `(run_date, symbol)` | Append-only daily history of `banking_stock_scores` |
| `banking_dashboard_latest` | `symbol` | Latest row per stock from `banking_features_final` joined with `final_score` |
| `banking_dashboard_top_picks` | `symbol` | Top 5 rows from `banking_dashboard_latest` ordered by `final_score DESC, symbol` |
| `banking_live_prices` | `(timestamp, symbol)` | 5-minute intraday `price` and `volume` bars (retained for 30 days) |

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
# On macOS / Linux / Codespaces
cp .env.example .env
# If Docker creates logs/ or data/ with restricted permissions on Linux:
chmod -R 777 logs data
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
3. All five DAGs start unpaused (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'false'`).
4. Trigger `banking_master_pipeline_dag` and wait for `trigger_ingestion`, `trigger_features`, and `trigger_scoring` to complete.
5. Trigger `banking_live_dag` once manually to populate `banking_live_prices` and `data/live/` even outside market hours.
   *(Scheduled runs outside `09:15–15:30 IST` or on NSE holidays automatically skip via `AirflowSkipException` instead of failing.)*
6. Verify CSV snapshots under `data/raw/`, `data/fundamentals/`, `data/features/`, `data/scores/`, `data/dashboard/`, and `data/live/`.

The Airflow PostgreSQL connection `stock_pipeline_postgres` is automatically configured via `AIRFLOW_CONN_STOCK_PIPELINE_POSTGRES` in `docker-compose.yml`.

## Metabase Dashboard Setup

Metabase runs at **http://localhost:3000** with `MB_REPORT_TIMEZONE=Asia/Kolkata`.

### Option A: Automated Setup Script

After completing the initial Metabase admin user setup in the UI and running `banking_master_pipeline_dag` + `banking_live_dag` once, run:

```powershell
$env:METABASE_EMAIL="you@example.com"
$env:METABASE_PASSWORD="your-metabase-password"
python scripts/setup_metabase.py
```

This registers `stock_pipeline_db` (`postgres:5432`), syncs the schema, and creates the **Banking Stocks Daily** dashboard with all 6 cards.

### Option B: Manual Card Definitions

| Card | Visualization | SQL Query |
|---|---|---|
| Top picks | Bar | `SELECT symbol, final_score, close, rsi, pe_ratio FROM banking_dashboard_top_picks ORDER BY final_score DESC, symbol;` |
| Latest snapshot | Table | `SELECT symbol, close, rsi, macd, volatility_20d, pe_ratio, final_score FROM banking_dashboard_latest ORDER BY final_score DESC, symbol;` |
| Price trend (% change) | Line | `WITH base AS (SELECT date, symbol, close, FIRST_VALUE(close) OVER (PARTITION BY symbol ORDER BY date) AS start_close FROM banking_features_final) SELECT date, symbol, ROUND(((close - start_close) / NULLIF(start_close, 0) * 100)::numeric, 2) AS pct_change FROM base ORDER BY date, symbol;` |
| Score breakdown | Stacked bar | `SELECT symbol, trend_score, momentum_score, volume_score, valuation_score, risk_score, pullback_score FROM banking_stock_scores ORDER BY final_score DESC, symbol;` |
| Live price (% change) | Line | `WITH base AS (SELECT timestamp, symbol, price, FIRST_VALUE(price) OVER (PARTITION BY symbol ORDER BY timestamp) AS start_price FROM banking_live_prices WHERE timestamp >= NOW() - INTERVAL '1 day') SELECT timestamp, symbol, ROUND(((price - start_price) / NULLIF(start_price, 0) * 100)::numeric, 2) AS pct_change FROM base ORDER BY timestamp, symbol;` |
| Score history | Line | `SELECT run_date, symbol, final_score FROM banking_score_history ORDER BY run_date, symbol;` |

Enable 1-minute dashboard auto-refresh for the live price card during market hours.

## Requirements-to-Evidence

| Requirement | Implementation / Evidence |
|---|---|
| External API ingestion | `yfinance==0.2.54` in `dags/banking_stock_ingestion_dag.py` & `dags/banking_live_dag.py` |
| Orchestrated batch DAGs (3+) | `banking_master_pipeline_dag`, `banking_ingestion_dag`, `banking_features_dag`, `banking_scoring_dag` |
| Intraday micro-batch DAG | `banking_live_dag` (`*/5 3-9 * * 1-5`, `AirflowSkipException` on holidays/off-hours, 30d retention) |
| CSV stage exports (3+) | `data/raw/`, `data/fundamentals/`, `data/features/`, `data/scores/`, `data/dashboard/`, `data/live/` |
| Relational warehouse | PostgreSQL 15 (`stock_pipeline_db`) with atomic `TRUNCATE` + `INSERT` & `ON CONFLICT` upserts |
| BI Dashboard | Metabase `v0.50.32` (`Asia/Kolkata` timezone), `scripts/setup_metabase.py`, `banking-stocks-dashboard.png` |
| Automated tests & CI | `tests/test_pipeline.py` and `.github/workflows/tests.yml` |

## Running Tests

Unit tests in `tests/test_pipeline.py` validate `pipeline_utils.py` (ticker list, `yfinance` normalization, indicator calculations, 0–9 scoring rules, record serialization) and Airflow `DagBag` structure/dependencies.

In an environment with the Python dependencies (`apache-airflow==2.9.2`, `yfinance==0.2.54`, `pandas`, `numpy`, `psycopg2-binary`) installed, run:

```powershell
python -m unittest discover -s tests -v
```

GitHub Actions automatically runs this suite on pushes and pull requests to `main` via `.github/workflows/tests.yml`.

## Stop & Clean Up

Stop containers while preserving PostgreSQL data:

```powershell
docker compose down
```

Stop containers and delete the `postgres-data` volume (resets all databases):

```powershell
docker compose down -v
```
