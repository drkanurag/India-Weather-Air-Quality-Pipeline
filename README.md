# India Weather and Air Quality Intelligence Pipeline

An end-to-end **daily batch** and **15-minute micro-batch** weather and air-quality intelligence pipeline for eight Indian cities (`Delhi`, `Mumbai`, `Bengaluru`, `Chennai`, `Kolkata`, `Hyderabad`, `Pune`, `Ahmedabad`) built with **Open-Meteo APIs**, **Apache Airflow 2.9.2**, **PostgreSQL 15**, **CSV snapshots**, and **Metabase**.

## Quick Start

All Docker Compose, configuration, Airflow DAG, database initialization, Metabase provisioning, and test files live in [`weather-pipeline-simple/`](weather-pipeline-simple/README.md).

**Windows PowerShell:**
```powershell
cd weather-pipeline-simple
Copy-Item .env.example .env
# Generate AIRFLOW_FERNET_KEY and update placeholders in .env:
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
docker compose up --build -d
docker compose ps
```

**macOS / Linux:**
```bash
cd weather-pipeline-simple
cp .env.example .env
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# On Linux, ensure Airflow UID 50000 owns logs/ and data/:
# sudo chown -R 50000:0 logs data && chmod -R u+rwX,g+rwX logs data
docker compose up --build -d
docker compose ps
```

- **Web Platform UI (Next.js + FastAPI)**: `http://127.0.0.1:3001` (FastAPI API docs at `http://127.0.0.1:8000/docs`, read-only `metabase_ro` DB account; `/metabase` discovers the live Metabase dashboard URL dynamically via `/api/v1/metabase/status`)
- **Airflow UI**: `http://127.0.0.1:8081` (DAGs start unpaused; trigger `weather_master_pipeline_dag` and `weather_live_dag`)
- **Metabase UI**: `http://127.0.0.1:3000` (**India Environmental Intelligence Dashboard**, `Asia/Kolkata` timezone, read-only `metabase_ro` DB account). Provision or restore idempotently without losing existing data using:
  ```powershell
  docker compose --profile provision run --rm metabase-provision
  ```

> **Metabase Image Tag Note:** `docker-compose.yml` uses `metabase/metabase:v0.50.32`. Run `docker pull metabase/metabase:v0.50.32` before starting the stack and replace the tag with a valid Metabase release tag if the pull fails.

## Key Capabilities
- **Commercial Full-Stack Platform (`frontend/` + `backend/`)**: 13-page **Next.js 16** (`React 19`, **Node.js 24 LTS**) + Tailwind CSS + Framer Motion + Recharts + Leaflet interactive web platform powered by a read-only **FastAPI** API (`http://127.0.0.1:8000/api/v1/*`) with Dark/Light modes, self-hosted `@fontsource-variable/inter` typography, explicit proxy route allowlist (`src/app/api/v1/[...path]/route.ts`), and automated `npm audit`, ESLint 9, and TypeScript CI gates.
- **7 Airflow DAGs**: `weather_master_pipeline_dag`, `weather_ingestion_dag`, `weather_data_quality_dag`, `weather_features_dag`, `weather_scoring_dag`, `weather_live_dag`, plus optional `weather_forecast_analytics_dag`.
- **Automated Data Quality Gate**: Validates completeness, missing values, duplicates, variable ranges, and timestamps into `data_quality_reports` and `data/quality/data_quality_report_<date>.csv` before feature engineering runs.
- **Timestamp-Aware Live Sync**: Preserves separate weather and air-quality observation timestamps with tolerance/staleness flagging (`weather_live_readings`, 30-day retention).
- **Calendar-Aware Features & Historical Scoring**: Continuous calendar rolling PM2.5 averages, completeness %, DoD/WoW deltas, `0–9` risk scoring with `Low`/`Moderate`/`High`/`Severe`/`Insufficient Data` categories, confidence indicators, and full standardized lookback historical scoring (`PIPELINE_HISTORICAL_DAYS`, default `90` days, `city_score_history`).
- **Measurable KPIs & Execution Reports**: Actual vs. target metrics in `pipeline_kpi_metrics`, stage-separated telemetry in `pipeline_api_metrics`, execution status reports in `pipeline_execution_reports`, and unit/PostgreSQL/API/deployment integration tests (see [`weather-pipeline-simple/docs/EXECUTION_REPORT.md`](weather-pipeline-simple/docs/EXECUTION_REPORT.md)).
- **27-Card Metabase Dashboard**: 8 KPI summary cards, 12 core analytical visualisations, 3 DQ/KPI/sync tables, a Geographical India City Risk & AQI pin map, 3 optional forecast/anomaly cards (24 core cards when optional analytics tables are not yet populated), and 4 Field Filters provisioned via `weather-pipeline-simple/metabase/setup_metabase.py`. See live screenshots under [`weather-pipeline-simple/docs/screenshots/`](weather-pipeline-simple/docs/screenshots/).

## Attribution
Weather and air-quality data by [Open-Meteo.com](https://open-meteo.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

For full architecture, data dictionary, feature & scoring formulas, Metabase card SQL, testing, troubleshooting, and limitations, see [`weather-pipeline-simple/README.md`](weather-pipeline-simple/README.md).
