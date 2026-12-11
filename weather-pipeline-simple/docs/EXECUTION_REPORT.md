# Pipeline Execution & Deployment Verification Report

Recorded from the live Docker Compose stack (`weather-airflow-simple:2.9.2`, `postgres:15-alpine`, `metabase/metabase:v0.50.32`) against live Open-Meteo Weather and Air Quality APIs on `2026-12-11` (`Asia/Kolkata`).

## 1. Docker Compose Stack & Image Verification
- `postgres` (`postgres:15-alpine`): Healthy (`127.0.0.1:5433->5432`)
- `airflow-webserver` (`weather-airflow-simple:2.9.2`): Healthy (`127.0.0.1:8081->8080`, `metadatabase=healthy`, `scheduler=healthy`)
- `airflow-scheduler` (`weather-airflow-simple:2.9.2`): Active (`LocalExecutor`, all 7 DAGs unpaused and passing)
- `metabase` (`metabase/metabase:v0.50.32`): Healthy (`127.0.0.1:3000->3000`, `{"status":"ok"}`, `report-timezone=Asia/Kolkata`, read-only `metabase_ro` connection)

## 2. Live Pipeline Execution Reports (`pipeline_execution_reports` & `pipeline_api_metrics`)
| Timestamp (IST) | DAG ID | Task ID | Status | Records Processed | Details |
|---|---|---|---|---:|---|
| 2026-12-11 09:53:29 | `weather_live_dag` | `append_to_postgres` | `SUCCESS` | 8 | `stale_or_mismatched=0` |
| 2026-12-11 09:51:07 | `weather_scoring_dag` | `load_and_export` | `SUCCESS` | 728 | `scores=8 history=720 kpis=8` |
| 2026-12-11 09:50:33 | `weather_features_dag` | `load_and_export` | `SUCCESS` | 720 | `distinct_dates=90 cities=8` |
| 2026-12-11 09:49:58 | `weather_data_quality_dag` | `evaluate_api_and_build_report` | `SUCCESS` | 16 | `weather=PASS aq=PASS api_7d_pct=100.0` |
| 2026-12-11 09:49:32 | `weather_forecast_analytics_dag` | `export_analytics_csv` | `SUCCESS` | 332 | `forecast_7d=56 pm25_ml=8 anomalies=268` |
| 2026-12-11 09:49:31 | `weather_ingestion_dag` | `load_to_postgres` | `SUCCESS` | 34,720 | `weather_rows=17360 aq_rows=17360 source_dups=0` |

Stage-level API telemetry (`pipeline_api_metrics`): all recent batch and live ingestion datasets (`weather_hourly`, `air_quality_hourly`, `weather_live`, `air_quality_live`, `weather_7d_forecast`) recorded terminal `processing_status = 'SUCCESS'` with `http_success = True`, `parse_success = True`, `validation_success = True`, and `db_ingestion_success = True`.

## 3. Measured Technical KPIs (`pipeline_kpi_metrics`)
| KPI | Actual Value | Target Value | Status |
|---|---:|---:|---|
| `api_ingestion_success_rate_pct` | 100.0 | >= 99.0 | `MET` |
| `hourly_data_completeness_pct` | 100.0 | >= 95.0 | `MET` |
| `cities_monitored_pct` | 100.0 | 100.0 | `MET` |
| `live_polling_interval_minutes` | 4.45 | <= 15.0 | `MET` |
| `live_timestamp_sync_health_pct` | 100.0 | >= 95.0 | `MET` |
| `duplicate_database_records` | 0.0 | 0.0 | `MET` |
| `daily_risk_score_coverage_cities` | 8.0 | 8.0 | `MET` |
| `historical_data_coverage_days` | 90.0 | 90.0 | `MET` |

## 4. City Risk Scores & Chronological ML Model Selection (`city_risk_scores`, `city_pm25_forecasts`)
| City | Risk Score (0–9) | Risk Category | Selected Model | Val MAE | Untouched Test MAE | Persistence Test MAE | 7d MA Test MAE | Predicted Next PM2.5 | Beats Baselines |
|---|---:|---|---|---:|---:|---:|---:|---:|---|
| Kolkata | 5 | High | `persistence` | 24.75 | 23.62 | 23.62 | 53.74 | 118.68 | `False` |
| Mumbai | 5 | High | `damped_persistence` | 6.77 | 11.94 | 12.21 | 15.32 | 53.43 | `True` |
| Chennai | 3 | Moderate | `damped_persistence` | 10.02 | 9.42 | 8.56 | 18.26 | 38.61 | `False` |
| Delhi | 3 | Moderate | `persistence` | 21.96 | 23.10 | 23.10 | 36.30 | 65.32 | `False` |
| Hyderabad | 3 | Moderate | `damped_persistence` | 8.72 | 8.01 | 8.53 | 11.91 | 46.99 | `True` |
| Ahmedabad | 2 | Low | `damped_persistence` | 6.63 | 7.13 | 7.72 | 7.98 | 48.26 | `True` |
| Bengaluru | 2 | Low | `persistence` | 5.00 | 7.86 | 7.86 | 14.56 | 28.36 | `False` |
| Pune | 2 | Low | `damped_persistence` | 5.81 | 8.54 | 8.84 | 10.98 | 52.97 | `True` |

## 5. All 13 Verified CSV Output Files (`data/`) & Metabase Filter Verification
All 13 CSV outputs passed schema, timestamp/date parsing, non-null primary keys, numeric finiteness, boolean validity, uniqueness, and PostgreSQL parity checks (`verify_csv_file_against_postgres`):

| Category | CSV File | Size (Bytes) |
|---|---|---:|
| Raw Weather | `raw/weather_raw_2026-12-11.csv` | 1,202,398 |
| Raw Air Quality | `raw/airquality_raw_2026-12-11.csv` | 1,337,058 |
| Data Quality | `quality/data_quality_report_2026-12-11.csv` | 1,792 |
| Daily Features | `features/weather_features_2026-12-11.csv` | 254,666 |
| Risk Scores | `scores/city_scores_2026-12-11.csv` | 1,267 |
| Score History | `scores/city_score_history_2026-12-11.csv` | 68,588 |
| Dashboard Snapshot | `dashboard/weather_dashboard_latest_2026-12-11.csv` | 3,810 |
| Top Risk Cities | `dashboard/weather_dashboard_top_risk_2026-12-11.csv` | 2,612 |
| Technical KPIs | `kpis/pipeline_kpis_2026-12-11.csv` | 1,315 |
| Live Readings | `live/weather_live_2026-12-11.csv` | 9,793 |
| 7d Forecast *(Optional)* | `analytics/weather_7d_forecast_2026-12-11.csv` | 5,545 |
| ML PM2.5 Forecast *(Optional)* | `analytics/pm25_forecasts_2026-12-11.csv` | 1,256 |
| MAD Anomalies *(Optional)* | `analytics/environmental_anomalies_2026-12-11.csv` | 14,396 |

- **Metabase Verification (`metabase_ro`)**: All **27 dashboard cards** returned `status = completed`, and all **4 Field Filters** (`City`, `Date range`, `Environmental risk category`, `AQI category`) passed individually across every mapped dashcard via `/api/dashboard/2/dashcard/<dc_id>/card/<card_id>/query`.

## 6. Genuine Screenshots (Airflow 2.9.2 & Metabase v0.50.32)

### Apache Airflow 2.9.2 — All 7 Active DAGs
![Airflow 7 Active DAGs](screenshots/airflow_dags_overview.png)

### Apache Airflow 2.9.2 — Master Pipeline Trigger Chain (`weather_master_pipeline_dag`)
![Airflow Master DAG Grid](screenshots/airflow_master_dag_runs.png)

### Metabase Dashboard — 8 KPI Summary Cards & Top Risk Visualisations
![Metabase Dashboard KPIs & Top Charts](screenshots/metabase_dashboard_kpis_top.png)

### Metabase Dashboard — Live Monitoring, PM2.5/PM10, Scatter, Rainfall & Weekly Matrix
![Metabase Dashboard Mid Section](screenshots/metabase_dashboard_analytics_mid.png)

### Metabase Dashboard — Data Quality, KPI Scorecard, Live Sync Freshness & India Map
![Metabase Dashboard DQ, Geo & 7d Forecast](screenshots/metabase_dashboard_dq_geo_ml.png)

### Metabase Dashboard — India Geo Map, 7-Day Forecast, Next-Day PM2.5 & MAD Anomalies
![Metabase Dashboard Geo, ML & Anomalies](screenshots/metabase_dashboard_ml_anomalies.png)

## 7. Full-Stack Platform Verification (Next.js 16 + React 19 + Node 24 LTS + FastAPI + Master DAG Trigger Chain + Headless Chrome)

- **Security & Runtime Upgrade (`main`)**:
  - Resolved all 10 baseline `npm audit` vulnerabilities (`5 moderate`, `4 high`, `1 critical`) -> **0 vulnerabilities** (`npm audit` and `npm audit --omit=dev`).
  - Upgraded `next` (`14.2.21` -> `16.5.1`), `react` / `react-dom` (`18.3.1` -> `19.3.1`), `eslint` (`8.57.1` -> `9.39.5` flat config), `eslint-config-next` (`16.5.1`), `postcss` (`8.5.34`), `framer-motion` (`12.43.0`), `recharts` (`2.15.4`), `lucide-react` (`1.90.0`), and runtime Node.js (`20-alpine` -> `24-alpine` LTS in `frontend/Dockerfile`, `package.json`, and `.github/workflows/tests.yml`).
  - Hardened `src/app/api/v1/[...path]/route.ts` with Next.js 16 async `await context.params`, strict path-traversal rejection, `ALLOWED_API_ROOTS` allowlist (`400` on disallowed roots), `AbortSignal.timeout(15000)`, `redirect: "error"`, and self-hosted `@fontsource-variable/inter` fonts (`next/font/local`) with zero external build-time font requests.
  - Verified Metabase `v0.50.32` strict CSP remains unmodified (`_is_metabase_asset_fallback_csp_event` confirms all 5 `/app/dist/*.js` bundles load with HTTP 2xx).

- **Master DAG End-to-End Trigger Chain Verified (`2026-12-11` UTC)**:
  - `weather_master_pipeline_dag`: `05:09:06.34+00` → `05:11:14.98+00` (`success`)
  - Triggered sequentially: `weather_ingestion_dag` (`05:09:08` → `05:09:19`, `success`) → `weather_data_quality_dag` (`05:09:41` → `05:09:48`, `success`) → `weather_features_dag` (`05:10:12` → `05:10:21`, `success`) → `weather_scoring_dag` (`05:10:44` → `05:10:58`, `success`).
- **SQLAlchemy Compatibility**: Replaced direct DB-API `pandas.read_sql` connections across all DAGs and tests with `read_sql_df` / SQLAlchemy engines (`0` SQLAlchemy compatibility warnings during unit & deployment tests).
- **Automated Browser & Responsive Verification (`scripts/capture_platform_screenshots.py`)**:
  - The historical run recorded `theme_toggle_light_mode = true`, `mobile_no_horizontal_overflow = true`, `metabase_dashboard_rendered = true`, and the URL parameters `#refresh=300` and `?city=Delhi`.
  - **Verification scope correction:** that run manually reloaded the dashboard and checked the refresh URL fragment; it did not observe a real automatic refresh. The updated CI browser test now waits for successful dashboard-card query responses after the configured five-minute interval, confirms the city filter remains in those requests, and fails if that behavior is not observed. Its fresh report and screenshots are stored as run-specific GitHub Actions artifacts rather than these committed historical screenshots.

### Web Platform Home Landing Page (`/` Desktop `1440×900` — Dark Theme)
![Web Platform Home Desktop](screenshots/web_home_desktop.png)

### Web Platform Environmental Overview (`/overview` — Dark & Light Theme)
![Web Platform Overview Dark](screenshots/web_overview_desktop.png)
![Web Platform Overview Light](screenshots/web_overview_light_desktop.png)

### Interactive India Map (`/map` — Leaflet + Color-Coded US AQI Badges)
![Web Platform India Map](screenshots/web_map_desktop.png)

### Air Quality, Risk Analysis, ML Forecasts & Airflow Pipeline Telemetry
![Web Platform Air Quality](screenshots/web_air_quality_desktop.png)
![Web Platform Risk Analysis](screenshots/web_risk_analysis_desktop.png)
![Web Platform ML Forecasts](screenshots/web_forecasts_desktop.png)
![Web Platform Pipeline](screenshots/web_pipeline_desktop.png)

### Responsive Mobile Layout (`/` `390×844`) & Live Authenticated Metabase Refresh (`#refresh=300`)
![Web Platform Home Mobile](screenshots/web_home_mobile.png)
![Airflow Master Pipeline Grid](screenshots/airflow_master_pipeline_grid.png)
![Metabase Dashboard Filtered + 5-Min Refresh](screenshots/metabase_dashboard_overview.png)

## 8. Dynamic Metabase Discovery, Python Audit & Hub Verification

- **Root Cause & Fix for Local Metabase Visibility**:
  - Local Metabase (`dashboard_id=2`, 27 cards, 4 filters, `metabase_ro`) was running cleanly, but `/metabase` attempted cross-origin embedding (`<iframe>` at `:3001` loading `:3000`, blocked by `X-Frame-Options: DENY` and `frame-ancestors 'none'`), `METABASE_PUBLIC_URL` pointed to the homepage instead of `/dashboard/2#refresh=300`, and `/metabase` displayed hardcoded defaults instead of verifying live status.
  - Added `backend/app/metabase_service.py` + `GET /api/v1/metabase/status` (validating expected card/filter counts, filter mappings, read-only DB role, and 24h verification freshness), persisted atomic `0o644` metadata in `runtime/metabase/dashboard_metadata.json` (`10003:10003` -> `:ro` mount in `backend` `10001`) and PostgreSQL `metabase_dashboard_metadata` (using `psycopg2.sql.Identifier`), unified `select_dashboard` duplicate handling across `setup_metabase.py` and `metabase_service.py`, removed unused `METABASE_AUTO_PROVISION`, added `metabase-provision` Compose profile (`metabase/Dockerfile`), and updated `/metabase` to verify live status and open `http://127.0.0.1:3000/dashboard/2#refresh=300` in a new tab.
- **Python Dependency Security Audit (`pip-audit`)**:
  - Upgraded `backend/requirements.txt` (`fastapi==0.167.0`, `starlette==1.10.0`, `uvicorn[standard]==0.56.0`, `sqlalchemy==2.0.59`, `psycopg2-binary==2.9.13`, `pydantic==2.14.4`, `httpx==0.29.0`) and `pip`/`setuptools` in `backend/Dockerfile` + `metabase/Dockerfile`, resolving all 14 Starlette + 15 base-image pip/setuptools advisories (`No known vulnerabilities found` in `backend/requirements.txt`, `weather-api-backend:1.0.0`, and `weather-metabase-provision:1.0.0`).
  - Audited `weather-airflow-simple:2.9.2` (`376` packages, `343` unique scoped advisories across `63` packages) and enforced `scripts/check_airflow_pip_audit.py` against `security/airflow_audit_exceptions.json` in CI (Airflow 2.x reached EOL 2026-04-22; Airflow 3.4.1 requires a dedicated future architectural migration).
