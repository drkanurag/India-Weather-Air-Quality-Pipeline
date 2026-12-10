# India Weather and Air Quality Pipeline

Daily batch and 15-minute micro-batch weather and air-quality analytics pipeline for 8 Indian cities using **Open-Meteo APIs**, **Apache Airflow (`2.9.2`)**, **PostgreSQL (`15-alpine`)**, **CSV snapshots**, and **Metabase (`v0.50.32`)**.

## Quick Start

All Docker Compose, Airflow DAG, database initialization, Metabase, and test files live in [`weather-pipeline-simple/`](weather-pipeline-simple/README.md).

**Windows PowerShell:**
```powershell
cd weather-pipeline-simple
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

**macOS / Linux / Codespaces:**
```bash
cd weather-pipeline-simple
cp .env.example .env
chmod -R 777 logs data
docker compose up --build -d
docker compose ps
```

- **Airflow UI**: [http://localhost:8081](http://localhost:8081) (`admin` / `admin` by default; DAGs start unpaused)
- **Metabase UI**: [http://localhost:3000](http://localhost:3000) (`MB_REPORT_TIMEZONE=Asia/Kolkata`, database `weather_pipeline_db`)

> **Metabase Image Tag Note:** `docker-compose.yml` uses `metabase/metabase:v0.50.32`. Run `docker pull metabase/metabase:v0.50.32` before starting the stack and replace the tag in `docker-compose.yml` with a valid Metabase release tag if the pull fails.

## Requirements-to-Evidence

| Requirement | Evidence |
|---|---|
| API source (batch, stream, or both) | Open-Meteo Weather & Air Quality APIs (`weather-pipeline-simple/dags/pipeline_utils.py`): **BOTH** — 60-day hourly batch + 15-minute micro-batch polling |
| 3+ DAGs with 3+ CSV outcomes | 5 DAGs in `weather-pipeline-simple/dags/` writing CSVs to `data/raw/`, `data/features/`, `data/scores/`, `data/dashboard/`, and `data/live/` |
| Metabase dashboard | Metabase `v0.50.32` in `docker-compose.yml`, 6-card dashboard **India Weather and Air Quality Daily** in `weather-pipeline-simple/metabase/cards.md` and `setup_metabase.py` |

For full architecture, data dictionary, feature/scoring rules, Metabase setup, testing, troubleshooting, and Open-Meteo CC BY 4.0 attribution, see [`weather-pipeline-simple/README.md`](weather-pipeline-simple/README.md).
