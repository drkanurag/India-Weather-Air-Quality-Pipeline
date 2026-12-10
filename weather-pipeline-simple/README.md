# India Weather and Air Quality Pipeline

An end-to-end **daily batch** and **15-minute micro-batch** pipeline for 8 Indian cities using the **Open-Meteo** weather and air-quality APIs, **Apache Airflow (`2.9.2`)**, **PostgreSQL (`15-alpine`)**, **CSV snapshots**, and **Metabase (`v0.50.32`)**.

## Overview

The pipeline tracks 8 Indian cities (`Delhi`, `Mumbai`, `Bengaluru`, `Chennai`, `Kolkata`, `Hyderabad`, `Pune`, `Ahmedabad`) using two complementary modes:

- **Mode: BOTH (Batch + Micro-Batch Polling)**
  - **Daily Batch (`weather_master_pipeline_dag`)**: Runs every day at `06:00 IST` (`00:30 UTC`) to fetch 60 days of hourly weather and air-quality history, aggregate complete days into daily features, compute a `0–9` city risk score, and update dashboard and history tables.
  - **15-Minute Micro-Batch (`weather_live_dag`)**: Polls Open-Meteo `current` endpoints every 15 minutes (`24x7`) because Open-Meteo has no push feed.

## Requirements-to-Evidence

| Requirement | Evidence in Project |
|---|---|
| 1. Clearly identified API source (batch, stream, or both) | Open-Meteo Weather & Air Quality APIs (`pipeline_utils.py`): **BOTH** — 60-day hourly batch (`weather_ingestion_dag`) + 15-minute micro-batch polling (`weather_live_dag`) |
| 2. At least 3 DAGs with at least 3 CSV outcomes | 5 DAGs (`weather_master_pipeline_dag`, `weather_ingestion_dag`, `weather_features_dag`, `weather_scoring_dag`, `weather_live_dag`) writing CSVs to `data/raw/`, `data/features/`, `data/scores/`, `data/dashboard/`, and `data/live/` |
| 3. Compulsory Metabase dashboard | Metabase `v0.50.32` service in `docker-compose.yml`, 6-card dashboard **India Weather and Air Quality Daily** in `metabase/cards.md` and `metabase/setup_metabase.py` |

## Architecture

```text
+--------------------------+       +-------------------------------+       +------------------------+
|  Open-Meteo APIs         |       |  Apache Airflow 2.9.2         |       |  PostgreSQL 15         |
|  - /v1/forecast          | ----> |  1. weather_master_pipeline   | ----> |  weather_pipeline_db   |
|  - /v1/air-quality       |       |  2. weather_ingestion_dag     |       |  (8 tables + staging)  |
|  (8 cities, 1 call each) |       |  3. weather_features_dag      |       +-----------+------------+
+--------------------------+       |  4. weather_scoring_dag       |                   |
                                   |  5. weather_live_dag (15m)    |                   v
                                   +---------------+---------------+       +------------------------+
                                                   |                       |  Metabase v0.50.32     |
                                                   v                       |  6-card Dashboard      |
                                   +-------------------------------+       |  (Asia/Kolkata)        |
                                   |  CSV Snapshots (./data/)      |       +------------------------+
                                   |  raw/ features/ scores/       |
                                   |  dashboard/ live/             |
                                   +-------------------------------+
```

## Services (`docker-compose.yml`)

| Service | Image / Build | Host Port | Purpose |
|---|---|---|---|
| `postgres` | `postgres:15-alpine` | `5433` (`-> 5432`) | Stores Airflow metadata, `weather_pipeline_db`, and `metabase` DB |
| `airflow-init` | `weather-airflow-simple:2.9.2` | — | Runs `airflow db migrate` and creates `admin` if missing |
| `airflow-webserver` | `weather-airflow-simple:2.9.2` | `8081` (`-> 8080`) | Airflow Web UI (`DAGS_ARE_PAUSED_AT_CREATION=false`, `/health` check) |
| `airflow-scheduler` | `weather-airflow-simple:2.9.2` | — | Schedules and executes DAGs using `LocalExecutor` |
| `metabase` | `metabase/metabase:v0.50.32` | `3000` (`-> 3000`) | BI dashboard (`MB_REPORT_TIMEZONE=Asia/Kolkata`, `/api/health` check) |

## Pipeline DAGs

| DAG ID | Schedule | Tasks | PostgreSQL Tables | CSV Exports (`data/`) |
|---|---|---|---|---|
| `weather_master_pipeline_dag` | Daily `30 0 * * *` (`06:00 IST`) | `trigger_ingestion` → `trigger_features` → `trigger_scoring` (`30m` timeout each) | — | — |
| `weather_ingestion_dag` | Triggered by master (`None`) | `[fetch_weather_hourly, fetch_air_quality_hourly]` → `load_to_postgres` | `weather_raw_hourly`, `air_quality_raw_hourly` | `raw/weather_raw_<date>.csv`, `raw/airquality_raw_<date>.csv` |
| `weather_features_dag` | Triggered by master (`None`) | `compute_daily_weather` → `compute_daily_air_quality` → `join_and_add_flags` → `load_and_export` | `weather_features_final` | `features/weather_features_<date>.csv` |
| `weather_scoring_dag` | Triggered by master (`None`) | `score_latest_rows` → `build_latest_snapshot` → `build_top_risk_cities` → `append_score_history` → `load_and_export` | `city_risk_scores`, `weather_dashboard_latest`, `weather_dashboard_top_risk_cities` (top 5), `city_score_history` | `scores/city_scores_<date>.csv`, `dashboard/weather_dashboard_latest_<date>.csv`, `dashboard/weather_dashboard_top_risk_<date>.csv` |
| `weather_live_dag` | Every 15 min `*/15 * * * *` (`24x7`) | `fetch_live_readings` → `append_to_postgres` → `export_live_csv` | `staging.weather_live_staging`, `weather_live_readings` (30-day retention) | `live/weather_live_<date>.csv` (all of today's rows) |

## Data Dictionary

### `weather_raw_hourly` (PK: `observed_at, city`)
- `observed_at` (`TIMESTAMPTZ`): Hourly timestamp in `Asia/Kolkata` (future hours dropped).
- `city` (`TEXT`): City name (`Delhi`, `Mumbai`, `Bengaluru`, `Chennai`, `Kolkata`, `Hyderabad`, `Pune`, `Ahmedabad`).
- `temperature_2m` (`DOUBLE PRECISION`): Air temperature at 2m (°C).
- `relative_humidity_2m` (`DOUBLE PRECISION`): Relative humidity at 2m (%).
- `apparent_temperature` (`DOUBLE PRECISION`): Feels-like temperature (°C).
- `precipitation` (`DOUBLE PRECISION`): Hourly precipitation (mm).
- `wind_speed_10m` (`DOUBLE PRECISION`): Wind speed at 10m (km/h).

### `air_quality_raw_hourly` (PK: `observed_at, city`)
- `observed_at` (`TIMESTAMPTZ`): Hourly timestamp in `Asia/Kolkata` (future hours dropped).
- `city` (`TEXT`): City name.
- `pm10` (`DOUBLE PRECISION`): Particulate matter ≤ 10 µm (µg/m³).
- `pm2_5` (`DOUBLE PRECISION`): Particulate matter ≤ 2.5 µm (µg/m³).
- `nitrogen_dioxide` (`DOUBLE PRECISION`): NO₂ concentration (µg/m³).
- `ozone` (`DOUBLE PRECISION`): O₃ concentration (µg/m³).
- `us_aqi` (`DOUBLE PRECISION`): US Air Quality Index.

### `weather_features_final` (PK: `date, city`)
Complete-day aggregations (today excluded):
- `date` (`DATE`), `city` (`TEXT`)
- `temp_mean`, `temp_max`, `temp_min`, `apparent_temp_max`, `humidity_mean`, `rain_sum_mm`, `wind_max_kmh`
- `pm25_mean`, `pm10_mean`, `no2_mean`, `ozone_max`, `aqi_max`, `aqi_category`
- `pm25_7d_avg` (7-day rolling mean of `pm25_mean`), `pm25_prev_7d_avg` (prior 7-day window)
- `pm25_rising_flag` (`1` if `pm25_7d_avg > 1.10 * pm25_prev_7d_avg`), `heat_level` (`2` if `>=40°C`, `1` if `>=35°C`, else `0`), `rain_flag` (`1` if `rain_sum_mm >= 20`), `humid_flag` (`1` if `humidity_mean >= 80`).

### `city_risk_scores` (PK: `city`)
- `city` (`TEXT`), `risk_score` (`INTEGER CHECK 0..9`), `aqi_points`, `pm25_trend_points`, `heat_points`, `rain_points`, `humidity_points`, `aqi_max`, `pm25_mean`, `apparent_temp_max`, `rain_sum_mm`, `score_date` (`DATE`).

### `weather_dashboard_latest` & `weather_dashboard_top_risk_cities` (PK: `city`)
- All columns from `weather_features_final` joined with `risk_score`. `weather_dashboard_top_risk_cities` keeps the top 5 cities ordered by `risk_score DESC, city`.

### `city_score_history` (PK: `run_date, city`)
- `run_date` (`DATE`), `city` (`TEXT`), `risk_score`, `aqi_points`, `pm25_trend_points`, `heat_points`, `rain_points`, `humidity_points`. Append-only with `ON CONFLICT DO UPDATE` so same-day re-runs are idempotent.

### `weather_live_readings` (PK: `observed_at, city`)
- `observed_at` (`TIMESTAMPTZ`), `city` (`TEXT`), `temperature_2m`, `relative_humidity_2m`, `apparent_temperature`, `precipitation`, `wind_speed_10m`, `pm2_5`, `pm10`, `us_aqi`. Rows older than 30 days are pruned on each run.

## Feature & Scoring Rules

- **AQI Category (`aqi_category` from `aqi_max`)**: `0–50` Good; `51–100` Moderate; `101–150` Unhealthy for Sensitive Groups; `151–200` Unhealthy; `201–300` Very Unhealthy; `>300` Hazardous.
- **0–9 Risk Score (`ScoringConfig` in `dags/pipeline_utils.py`)**:
  - `aqi_points`: `<=50` → `0`; `51–100` → `1`; `101–150` → `2`; `151–200` → `3`; `>200` → `4`
  - `pm25_trend_points`: `+1` if `pm25_rising_flag == 1`
  - `heat_points`: `heat_level` (`0`, `1`, or `2`)
  - `rain_points`: `+1` if `rain_flag == 1`
  - `humidity_points`: `+1` if `humid_flag == 1`
  - Missing values score `0`. **Disclaimer: These are teaching thresholds, not health advice.**

## How to Run

### Prerequisites
- Docker Desktop (with Docker Compose v2) and internet access.

### 1. Configure `.env`

**Windows PowerShell:**
```powershell
cd weather-pipeline-simple
Copy-Item .env.example .env
```

**macOS / Linux / Codespaces:**
```bash
cd weather-pipeline-simple
cp .env.example .env
chmod -R 777 logs data
```

To generate a fresh Fernet key for `AIRFLOW_FERNET_KEY`:
```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Start the Stack
```powershell
docker compose up --build -d
docker compose ps
```

Wait until `postgres`, `airflow-webserver`, and `metabase` show `healthy`.

### 3. Trigger the Pipelines
1. Open Airflow at **http://localhost:8081** (`admin` / `admin` or `AIRFLOW_ADMIN_PASSWORD` from `.env`). All 5 DAGs start unpaused.
2. Trigger `weather_master_pipeline_dag` and wait for `trigger_ingestion`, `trigger_features`, and `trigger_scoring` to complete.
3. Trigger `weather_live_dag` once (or wait up to 15 minutes) to populate `weather_live_readings` and `data/live/`.
4. Verify CSV files in `data/raw/`, `data/features/`, `data/scores/`, `data/dashboard/`, and `data/live/`.

## Metabase Setup

1. Open **http://localhost:3000** and complete initial admin setup.
2. Add a PostgreSQL database: Host `postgres`, Port `5432`, Database `weather_pipeline_db`, User/Password from `.env`.
3. Click **Sync database schema now**.
4. Create dashboard **India Weather and Air Quality Daily** using the 6 SQL card definitions in [`metabase/cards.md`](metabase/cards.md), add **City** and **Date range** filters, and set auto-refresh to **5 minutes**.
5. *(Optional)* Run the automated provisioning helper:
   ```powershell
   $env:METABASE_EMAIL="you@example.com"
   $env:METABASE_PASSWORD="your-password"
   python metabase/setup_metabase.py
   ```

## Running Tests

```powershell
cd weather-pipeline-simple
python -m unittest discover -s tests -v
```

GitHub Actions runs the full suite (including `DagBag` validation with `apache-airflow==2.9.2` and official constraints) via `.github/workflows/tests.yml`.

## Troubleshooting

- **Open-Meteo API errors or HTTP 429**: `fetch_open_meteo_json` retries 3 times with exponential backoff (30s timeout). If rate-limited (`429`), wait a few minutes and retry the task.
- **Empty Metabase tables after first start**: Run `weather_master_pipeline_dag` and `weather_live_dag` first, then go to Metabase **Admin → Databases → Weather Pipeline DB → Sync database schema now**.
- **Metabase image pull fails**: Run `docker pull metabase/metabase:v0.50.32` to verify the image tag; if the pull fails, replace `v0.50.32` in `docker-compose.yml` with a valid Metabase release tag.
- **Linux / Codespaces permission errors in `logs/` or `data/`**: Ensure `logs/.gitkeep` exists and run `chmod -R 777 logs data` before `docker compose up`.

## Limitations & Attribution

- **Model-based data**: Open-Meteo provides numerical weather and atmospheric model outputs, not direct ground-station sensor readings.
- **Polling vs. streaming**: `weather_live_dag` polls Open-Meteo every 15 minutes; Open-Meteo does not offer a push-based streaming feed.
- **Teaching thresholds**: The `0–9` risk score is an educational composite metric and is not medical or health advice.
- **Attribution**: Weather and air-quality data by [Open-Meteo.com](https://open-meteo.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## Stop & Clean Up

```powershell
docker compose down      # Stop containers, keep Postgres volume
docker compose down -v   # Stop containers and delete Postgres volume
```
