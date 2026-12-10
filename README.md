# Banking Stock Pipeline

Daily and intraday analytics pipeline for major Indian banking stocks (NSE) using **Yahoo Finance (`yfinance==0.2.54`)**, **Apache Airflow (`2.9.2`)**, **PostgreSQL (`15-alpine`)**, **CSV snapshots**, and **Metabase (`v0.50.32`)**.

![Banking Stocks Daily Dashboard](banking-pipeline-simple/banking-stocks-dashboard.png)

## Quick Start

All Docker Compose, Airflow DAG, database initialization, Metabase provisioning, and test files live inside [`banking-pipeline-simple/`](banking-pipeline-simple/README.md).

```powershell
cd banking-pipeline-simple
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

- **Airflow UI**: [http://localhost:8081](http://localhost:8081) (`admin` / `admin` by default, configured via `AIRFLOW_ADMIN_PASSWORD` in `.env`; DAGs start unpaused)
- **Metabase UI**: [http://localhost:3000](http://localhost:3000) (`MB_REPORT_TIMEZONE=Asia/Kolkata`, connects to PostgreSQL `postgres:5432` / host port `5433`, database `stock_pipeline_db`)

Trigger `banking_master_pipeline_dag` for the daily batch run, and trigger `banking_live_dag` once to populate intraday 5-minute bars.

## What's Inside

- **8 Tracked NSE Banking Stocks**: `HDFCBANK.NS`, `ICICIBANK.NS`, `SBIN.NS`, `AXISBANK.NS`, `KOTAKBANK.NS`, `INDUSINDBK.NS`, `BANKBARODA.NS`, `PNB.NS`.
- **5 Airflow DAGs** (`banking-pipeline-simple/dags/`):
  - `banking_master_pipeline_dag`: Runs weekdays at `00:30 UTC` (`06:00 IST`) to orchestrate ingestion, feature engineering, and scoring (`15m` execution timeout per trigger).
  - `banking_ingestion_dag`: Fetches 365 days of daily OHLCV prices and fundamentals in parallel into `banking_raw_prices` and `banking_fundamentals`.
  - `banking_features_dag`: Computes technical indicators (`MA20`, `MA30`, 14-day SMA `RSI`, `MACD`, 20-day return std `volatility_20d`, `drawdown_pct`, `volume_spike_ratio`) and trend/momentum/volume flags into `banking_features_final`.
  - `banking_scoring_dag`: Scores each stock on a `0–9` scale into `banking_stock_scores`, appends daily snapshots to `banking_score_history`, and updates `banking_dashboard_latest` and `banking_dashboard_top_picks` (`LIMIT 5`).
  - `banking_live_dag`: Polls 5-minute bars every 5 minutes on weekdays (`03:00–09:55 UTC`, skipping outside `09:15–15:30 IST` and on NSE holidays via `AirflowSkipException`), upserts into `banking_live_prices`, and prunes bars older than 30 days.
- **Reproducible Metabase Setup**: `banking-pipeline-simple/scripts/setup_metabase.py` provisions the database connection and 6 dashboard cards (including `% change` price/live charts with `symbol` filters and `Score history`).
- **Unit Tests & CI**: `banking-pipeline-simple/tests/test_pipeline.py` runs via `.github/workflows/tests.yml`.

For full configuration details, data dictionary, scoring rules, Metabase SQL cards, and cleanup commands, see [`banking-pipeline-simple/README.md`](banking-pipeline-simple/README.md).
