# Banking Stock Pipeline

Daily and intraday analytics pipeline for major Indian banking stocks (NSE) using **Yahoo Finance (`yfinance`)**, **Apache Airflow**, **PostgreSQL**, **CSV snapshots**, and **Metabase**.

![Banking Stocks Daily Dashboard](banking-pipeline-simple/banking-stocks-dashboard.png)

## Quick Start

All Docker Compose, Airflow DAG, database initialization, and test files live inside [`banking-pipeline-simple/`](banking-pipeline-simple/README.md).

```powershell
cd banking-pipeline-simple
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

- **Airflow UI**: [http://localhost:8081](http://localhost:8081) (`admin` / `admin` by default, configured via `AIRFLOW_ADMIN_PASSWORD` in `.env`)
- **Metabase UI**: [http://localhost:3000](http://localhost:3000) (connects to PostgreSQL host `postgres`, port `5432`, database `stock_pipeline_db`)

Unpause the 5 DAGs in Airflow, trigger `banking_master_pipeline_dag` for the daily batch run, and trigger `banking_live_dag` once to populate intraday 5-minute bars.

## What's Inside

- **8 Tracked NSE Banking Stocks**: `HDFCBANK.NS`, `ICICIBANK.NS`, `SBIN.NS`, `AXISBANK.NS`, `KOTAKBANK.NS`, `INDUSINDBK.NS`, `BANKBARODA.NS`, `PNB.NS`.
- **5 Airflow DAGs** (`banking-pipeline-simple/dags/`):
  - `banking_master_pipeline_dag`: Runs weekdays at `00:30 UTC` (`06:00 IST`) to orchestrate ingestion, feature engineering, and scoring.
  - `banking_ingestion_dag`: Fetches 365 days of daily OHLCV prices and fundamentals into `banking_raw_prices` and `banking_fundamentals`.
  - `banking_features_dag`: Computes technical indicators (`MA20`, `MA30`, `RSI`, `MACD`, `volatility_20d`, `drawdown_pct`, `volume_spike_ratio`) and trend/momentum/volume flags into `banking_features_final`.
  - `banking_scoring_dag`: Scores each stock on a `0–9` scale into `banking_stock_scores`, `banking_dashboard_latest`, and `banking_dashboard_top_picks`.
  - `banking_live_dag`: Polls 5-minute bars every 5 minutes on weekdays (`04:00–09:55 UTC`) and upserts into `banking_live_prices`.
- **CSV Snapshots**: Saved automatically to `banking-pipeline-simple/data/` across `raw/`, `fundamentals/`, `features/`, `scores/`, `dashboard/`, and `live/`.
- **Unit Tests**: `banking-pipeline-simple/tests/test_pipeline.py` verifies `pipeline_utils.py` and Airflow `DagBag` structure (`python -m unittest discover -s tests` from `banking-pipeline-simple/`).

For full configuration details, scoring rules, Metabase card setup, and cleanup commands, see [`banking-pipeline-simple/README.md`](banking-pipeline-simple/README.md).
