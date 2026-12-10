# Banking Stock Pipeline

Daily Indian bank-stock analytics using Yahoo Finance, Apache Airflow, PostgreSQL, CSV snapshots, and Metabase.

Yahoo Finance is polled with `yfinance`; the five-minute DAG is a scheduled micro-batch, not a push-based streaming feed.

## Pipeline

| DAG ID | Schedule | Output |
|---|---|---|
| `banking_ingestion_dag` | Triggered by master, weekdays | `banking_raw_prices`, `banking_fundamentals`; `data/raw/` and `data/fundamentals/` |
| `banking_features_dag` | Triggered by master | `banking_features_final`; `data/features/` |
| `banking_scoring_dag` | Triggered by master | `banking_stock_scores`, `banking_dashboard_latest`, `banking_dashboard_top_picks`; `data/scores/` and `data/dashboard/` |
| `banking_live_dag` | Every five minutes, weekdays, 04:00–09:55 UTC | `banking_live_prices`; `data/live/` |
| `banking_master_pipeline_dag` | Weekdays at 00:30 UTC (06:00 IST) | Triggers ingestion, features, and scoring in order |

The batch pipeline fetches 365 days of daily OHLCV history and fundamentals for HDFCBANK, ICICIBANK, SBIN, AXISBANK, KOTAKBANK, INDUSINDBK, BANKBARODA, and PNB (NSE `.NS` symbols). Technical features include MA20/MA30, RSI, MACD, volatility, volume spike, drawdown, and trend/momentum flags.

Scores range from 0 to 9: trend +2, momentum +2, volume spike +1, P/E below 12 +2 (P/E 12–20 +1), beta below 0.5 +1, and drawdown below -5% +1. Missing P/E or beta earns zero points.

Yahoo Finance has no push feed. The live DAG polls five-minute bars during the Indian market window; it upserts by timestamp and symbol so repeated polls do not duplicate a bar. Yahoo may return the latest trading day's bars when triggered outside market hours. Empty price responses fail the task and are retried once after five minutes.

## Start the stack

Requires Docker Desktop and internet access.

```powershell
docker compose up --build -d
docker compose ps
```

In this workspace, port 8080 is already used by another application, so Airflow is published on **http://localhost:8081**. Metabase is at **http://localhost:3000**. The Airflow login is `admin` and the password is the `AIRFLOW_ADMIN_PASSWORD` value in `.env` (default `admin`).

Unpause the five DAGs in Airflow. Trigger `banking_master_pipeline_dag` and wait for its three tasks to finish. Trigger `banking_live_dag` once manually to populate its table and CSV even when outside the scheduled market window. Confirm CSVs under `data/raw/`, `data/fundamentals/`, `data/features/`, `data/scores/`, `data/dashboard/`, and `data/live/`.

The Airflow data connection `stock_pipeline_postgres` is configured by Compose. PostgreSQL databases `stock_pipeline_db` and `metabase` are initialized on the first start.

## Metabase dashboard

After the first successful master run, set up Metabase at http://localhost:3000 and add a PostgreSQL database:

- Host: `postgres`
- Port: `5432`
- Database: `stock_pipeline_db`
- Username/password: `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env`

Sync the database schema, then create and save these five cards to a dashboard named **Banking Stocks Daily**:

| Card | Visualization | Table and fields |
|---|---|---|
| Top picks | Bar | `banking_dashboard_top_picks`: `symbol` by `final_score` |
| Latest snapshot | Table | `banking_dashboard_latest`: `symbol`, `close`, `rsi`, `macd`, `pe_ratio`, `final_score` |
| Price trend | Line | `banking_features_final`: `date` and `close`, breakout/series by `symbol` |
| Score breakdown | Stacked bar | `banking_stock_scores`: score components by `symbol` |
| Live price | Line | `banking_live_prices`: `timestamp` and `price`, series by `symbol` |

Enable one-minute dashboard auto-refresh for the live card during market hours. Capture a screenshot of the completed dashboard for submission.

## Stop

```powershell
docker compose down
```

Use `docker compose down -v` only if you also intend to delete the PostgreSQL data volume.
