# India Weather and Air Quality Intelligence Pipeline

An end-to-end **daily batch** and **15-minute micro-batch** environmental analytics platform covering eight major Indian cities (`Delhi`, `Mumbai`, `Bengaluru`, `Chennai`, `Kolkata`, `Hyderabad`, `Pune`, `Ahmedabad`) using **Open-Meteo APIs**, **Apache Airflow 2.9.2**, **PostgreSQL 15**, **CSV snapshots**, and **Metabase**.

---

## Table of Contents
1. [Executive Summary](#1-executive-summary)
2. [Problem Statement & Business Objectives](#2-problem-statement--business-objectives)
3. [Project Scope & Business Use Cases](#3-project-scope--business-use-cases)
4. [Technology Stack](#4-technology-stack)
5. [System Architecture & Data Flow](#5-system-architecture--data-flow)
6. [Batch vs. Micro-Batch Processing](#6-batch-vs-micro-batch-processing)
7. [Apache Airflow DAGs](#7-apache-airflow-dags)
8. [API Source & Telemetry Documentation](#8-api-source--telemetry-documentation)
9. [Database Architecture & Data Dictionary](#9-database-architecture--data-dictionary)
10. [Feature Engineering Formulas & Purpose](#10-feature-engineering-formulas--purpose)
11. [Environmental Risk Scoring & Categories](#11-environmental-risk-scoring--categories)
12. [Data Quality Methodology](#12-data-quality-methodology)
13. [KPI Definitions & Targets](#13-kpi-definitions--targets)
14. [Metabase Dashboard Documentation](#14-metabase-dashboard-documentation)
15. [CSV Output Documentation](#15-csv-output-documentation)
16. [Optional Advanced Analytics](#16-optional-advanced-analytics)
17. [Installation & Docker Configuration (Windows / macOS / Linux)](#17-installation--docker-configuration-windows--macos--linux)
18. [Testing & CI Instructions](#18-testing--ci-instructions)
19. [Troubleshooting Guide](#19-troubleshooting-guide)
20. [Limitations & Future Scope](#20-limitations--future-scope)
21. [API Attribution & Licensing](#21-api-attribution--licensing)
22. [Assignment Requirements Mapping](#22-assignment-requirements-mapping)

---

## 1. Executive Summary
The **India Weather and Air Quality Intelligence Pipeline** automates the collection, validation, transformation, risk scoring, KPI tracking, and visual reporting of meteorological and air-quality conditions across eight Indian metropolitan regions. It combines a configurable 90-day default historical daily batch workflow (`weather_master_pipeline_dag`) with a 15-minute intraday micro-batch polling workflow (`weather_live_dag`), backed by automated data quality gating (`weather_data_quality_dag`), PostgreSQL persistence, 13 CSV snapshots, and a 27-card **India Environmental Intelligence Dashboard** in Metabase.

## 2. Problem Statement & Business Objectives
Urban weather and air quality fluctuate rapidly across Indian cities, yet raw meteorological and atmospheric feeds often arrive at different cadences, contain missing or out-of-range values, and lack an integrated daily summary for operations or academic decision-making.

**Objectives:**
- Centralise multi-city hourly and live weather and air-quality observations into a structured relational warehouse.
- Enforce automated data quality validation before downstream transformations run.
- Compute calendar-aware trends, completeness metrics, and an explainable `0–9` environmental risk score.
- Track pipeline reliability and data quality via measurable KPIs.
- Deliver interactive self-service BI reporting with least-privilege read-only database access.

## 3. Project Scope & Business Use Cases
- **Scope**: 8 configurable Indian cities (`config/cities.json`), configurable 90-day default hourly lookback (`PIPELINE_HISTORICAL_DAYS`, 14–92 days) + 15-minute live polling, automated DQ gating, historical & daily risk scoring, KPI reporting, optional 7-day forecast + chronological ML/baseline PM2.5 selection + anomaly detection, and 27-card Metabase BI.
- **Business Use Cases**:
  - **Campus & Outdoor Operations**: Monitor heat index (`apparent_temp_max`), heavy rain (`rain_sum_mm >= 20`), and high US AQI alerts.
  - **Urban Logistics & Workforce Planning**: Compare city-by-city weekly pollution intensity and live temperature curves.
  - **Data Engineering Governance**: Audit API uptime, hourly completeness, duplicate prevention, and timestamp lag across heterogeneous sources.

## 4. Technology Stack
| Layer | Technology | Version / Notes |
|---|---|---|
| Data Source | Open-Meteo Weather & Air Quality APIs | Free REST JSON (no API key, CC BY 4.0) |
| Orchestration | Apache Airflow (`LocalExecutor`) | `apache/airflow:2.9.2` |
| Processing & Analytics | Python, Pandas, NumPy, SQLAlchemy | Bundled in Airflow 2.9.2 + FastAPI services |
| Warehouse & Metadata DB | PostgreSQL | `postgres:15-alpine` (`weather_pipeline_db`, `metabase`, `metabase_ro` read-only role) |
| Backend REST API | FastAPI + Uvicorn + SQLAlchemy | `weather-api-backend:1.0.0` (`127.0.0.1:8000`, read-only `/api/v1/*`, `GET /api/v1/metabase/status`, `TTLCache`, GZip, `fastapi==0.167.0` / `starlette==1.10.0`) |
| Web Frontend | Next.js 16.5.1 + React 19.3.1 + TypeScript 5.9 + Tailwind + Framer Motion 12 + Recharts 2.15 + Leaflet 1.9 | `weather-web-frontend:1.0.0` (`127.0.0.1:3001`, **Node.js 24 LTS**, 13 interactive views, Dark/Light mode, self-hosted Inter font, allowlisted `/api/v1/*` proxy) |
| File Exports | Local CSV stage store (`file_store.py`) | Date-stamped snapshots under `data/` |
| BI Visualisation | Metabase | `metabase/metabase:v0.50.32` (`Asia/Kolkata`, companion 27-card dashboard) |
| Containers & CI | Docker Compose & GitHub Actions | `tests.yml` with official Airflow constraints, backend/frontend builds & Playwright checks |

## 5. System Architecture & Data Flow

### System Architecture
```text
+-----------------------------------+
| Open-Meteo REST APIs (CC BY 4.0)  |
| - /v1/forecast (weather + 7d)     |
| - /v1/air-quality (pollutants/AQI)|
+-----------------+-----------------+
                  |  HTTPS (5s connect / 25s read; 3 attempts with bounded backoff)
                  v
+-----------------------------------+       +----------------------------------+
| Apache Airflow 2.9.2              | ----> | CSV Stage Store (./data/)        |
| 1. weather_master_pipeline_dag    |       | raw/ quality/ features/ scores/  |
| 2. weather_ingestion_dag          |       | dashboard/ live/ kpis/ analytics/|
| 3. weather_data_quality_dag       |       +----------------------------------+
| 4. weather_features_dag           |
| 5. weather_scoring_dag            |
| 6. weather_live_dag (15m poll)    |
| 7. weather_forecast_analytics_dag |
+-----------------+-----------------+
                  |  Atomic transactions + UPSERTs
                  v
+-----------------------------------+       +----------------------------------+
| PostgreSQL 15                     | ----> | Metabase v0.50.32 (:3000)        |
| DB: weather_pipeline_db           |  RO   | India Environmental Intelligence |
| User: metabase_ro (SELECT only)   | user  | Dashboard (27 Cards, 4 Filters)  |
|                                   |       +----------------------------------+
|                                   |
|                                   |  RO   +----------------------------------+
|                                   | ----> | FastAPI Backend (:8000)          |
+-----------------------------------+ user  | /api/v1/* -> Next.js UI (:3001)  |
                                            +----------------------------------+
```

### End-to-End Batch Data Flow
```text
Open-Meteo APIs ──▶ [weather_ingestion_dag] ──▶ weather_raw_hourly + air_quality_raw_hourly + pipeline_api_metrics
                                                          │
                                                          ▼
                                            [weather_data_quality_dag] ──▶ data_quality_reports + data_quality_report_<date>.csv
                                                          │ (Gate passes unless CRITICAL_FAIL)
                                                          ▼
                                            [weather_features_dag] ──▶ weather_features_final + weather_features_<date>.csv
                                                          │
                                                          ▼
                                            [weather_scoring_dag] ──▶ city_risk_scores + city_score_history
                                                                      weather_dashboard_latest + top_risk_cities
                                                                      pipeline_kpi_metrics + CSV exports
```

## 6. Batch vs. Micro-Batch Processing
- **Daily Batch (`weather_master_pipeline_dag`)**: Runs once daily at `06:00 IST` (`30 0 * * *` UTC), pulling 90 days of hourly history (`past_days=90`) via non-destructive `UPSERT`, validating quality, masking out-of-range spikes during transformation while keeping raw tables intact, aggregating **complete** calendar days (excluding today), and scoring every eligible day.
- **Intraday Micro-Batch (`weather_live_dag`)**: Runs every 15 minutes (`*/15 * * * *`) against Open-Meteo's `current` endpoints. **This is scheduled micro-batch polling, not true event-driven streaming**, because Open-Meteo does not offer a WebSocket, SSE, or webhook push feed.

## 7. Apache Airflow DAGs
| DAG ID | Schedule | Task Chain | Primary Tables Written | CSV Outputs |
|---|---|---|---|---|
| `weather_master_pipeline_dag` | `30 0 * * *` (`06:00 IST`) | `trigger_ingestion` → `trigger_data_quality` → `trigger_features` → `trigger_scoring` (`30m` run deadline, `20m` per child, `failed_states=['failed']`) | — | — |
| `weather_ingestion_dag` | `None` (Master) | `[fetch_weather_hourly, fetch_air_quality_hourly]` → `load_to_postgres` | `weather_raw_hourly`, `air_quality_raw_hourly`, `pipeline_api_metrics` | `raw/weather_raw_<date>.csv`, `raw/airquality_raw_<date>.csv` |
| `weather_data_quality_dag` | `None` (Master) | `[validate_weather_quality, validate_air_quality]` → `evaluate_api_and_build_report` → `gate_downstream_pipeline` | `data_quality_reports` | `quality/data_quality_report_<date>.csv` |
| `weather_features_dag` | `None` (Master) | `compute_daily_weather` → `compute_daily_air_quality` → `join_and_add_flags` → `load_and_export` | `weather_features_final` | `features/weather_features_<date>.csv` |
| `weather_scoring_dag` | `None` (Master) | `score_latest_rows` → `build_latest_snapshot` → `build_top_risk_cities` → `append_score_history` → `compute_pipeline_kpis` → `load_and_export` | `city_risk_scores`, `weather_dashboard_latest`, `weather_dashboard_top_risk_cities`, `city_score_history`, `pipeline_kpi_metrics` | `scores/city_scores_<date>.csv`, `scores/city_score_history_<date>.csv`, `dashboard/weather_dashboard_latest_<date>.csv`, `dashboard/weather_dashboard_top_risk_<date>.csv`, `kpis/pipeline_kpis_<date>.csv` |
| `weather_live_dag` | `*/15 * * * *` (`24x7`) | `fetch_live_readings` → `append_to_postgres` → `export_live_csv` | `weather_live_readings` (30d retention), `pipeline_api_metrics` | `live/weather_live_<date>.csv` |
| `weather_forecast_analytics_dag` *(Optional)* | `0 1 * * *` (`06:30 IST`) | `fetch_7d_weather_forecast` → `run_pm25_forecast_and_anomalies` → `export_analytics_csv` | `weather_7d_forecast`, `city_pm25_forecasts`, `city_environmental_anomalies` | `analytics/weather_7d_forecast_<date>.csv`, `analytics/pm25_forecasts_<date>.csv`, `analytics/environmental_anomalies_<date>.csv` |

## 8. API Source & Telemetry Documentation
- **Weather Forecast Endpoint**: `https://api.open-meteo.com/v1/forecast`
  - Hourly: `temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,wind_speed_10m,surface_pressure,cloud_cover,wind_gusts_10m` (`past_days=${PIPELINE_HISTORICAL_DAYS:-90}`, `forecast_days=1`, `timezone=Asia/Kolkata`; Open-Meteo `/v1/forecast` verified range: `0..93` `past_days`, capped at `92` by `OPEN_METEO_FORECAST_MAX_PAST_DAYS`)
  - Live: `current=temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,wind_speed_10m,surface_pressure,cloud_cover,wind_gusts_10m`
  - Optional 7d Forecast: `daily=temperature_2m_max,temperature_2m_min,apparent_temperature_max,precipitation_sum,wind_speed_10m_max` (`forecast_days=7`)
- **Air Quality Endpoint**: `https://air-quality-api.open-meteo.com/v1/air-quality`
  - Hourly: `pm10,pm2_5,nitrogen_dioxide,ozone,us_aqi,carbon_monoxide,sulphur_dioxide,dust,uv_index` (`past_days=${PIPELINE_HISTORICAL_DAYS:-90}`, `forecast_days=1`, `timezone=Asia/Kolkata`)
  - Live: `current=pm2_5,pm10,us_aqi,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone,dust,uv_index`
- **Multi-City Batching & Resilience**: Sends all configured cities (`config/cities.json`) in a single HTTP GET call (separate `5s` connect and `25s` read timeouts, three total attempts, exponential backoff with jitter, and a `10s` cap on `Retry-After` delays for HTTP `429, 500, 502, 503, 504`). Permanent HTTP errors are not retried. Reads JSON error `reason` on HTTP `>= 400`, validates list length == city count, drops future hours `> now(Asia/Kolkata)`, preserves nulls as `NaN`/`NULL`, and logs stage-separated telemetry (`http_success`, `parse_success`, `validation_success`, `db_ingestion_success`, `duplicates_detected`) to `pipeline_api_metrics` plus run outcomes to `pipeline_execution_reports`.

## 9. Database Architecture & Data Dictionary
PostgreSQL runs two databases created by `initdb/01_create_databases.sql`: `weather_pipeline_db` (analytics warehouse) and `metabase` (Metabase settings). `initdb/02_create_readonly_user.sh` creates `metabase_ro` with read-only `SELECT` privileges (including `ALTER DEFAULT PRIVILEGES`), and `ensure_readonly_analytics_role` also ensures these read-only grants on existing upgraded deployments. Snapshot tables use atomic transactions (`CREATE TABLE IF NOT EXISTS` + `TRUNCATE` + `ALTER TABLE ...` + `INSERT`), while longitudinal tables (`weather_raw_hourly`, `air_quality_raw_hourly`, `weather_features_final`, `city_score_history`, `weather_live_readings`) use `ON CONFLICT DO UPDATE` upserts so multi-month history is preserved across refreshes.

- **`weather_raw_hourly`** (`PK: observed_at, city`): `observed_at` (`TIMESTAMPTZ`), `city`, `temperature_2m`, `relative_humidity_2m`, `apparent_temperature`, `precipitation`, `wind_speed_10m`, `surface_pressure`, `cloud_cover`, `wind_gusts_10m`.
- **`air_quality_raw_hourly`** (`PK: observed_at, city`): `observed_at` (`TIMESTAMPTZ`), `city`, `pm10`, `pm2_5`, `nitrogen_dioxide`, `ozone`, `us_aqi`, `carbon_monoxide`, `sulphur_dioxide`, `dust`, `uv_index`.
- **`pipeline_api_metrics`** (`PK: recorded_at, dag_id, task_id, dataset_name`): `mode`, `endpoint`, `http_status`, `http_success`, `parse_success`, `validation_success`, `db_ingestion_success`, `success`, `duration_ms`, `records_fetched`, `error_reason`, `duplicates_detected`.
- **`pipeline_execution_reports`** (`PK: executed_at, dag_id, task_id`): `execution_status` (`SUCCESS`/`FAILED`), `records_processed`, `failure_reason`, `details`.
- **`data_quality_reports`** (`PK: report_date, dataset_name, city`): `total_rows`, `complete_day_rows`, `expected_complete_day_rows`, `completeness_pct`, `missing_values_count`, `missing_dates_count`, `missing_observations_count`, `duplicate_records_count`, `ingestion_duplicates_detected`, `out_of_range_count`, `invalid_timestamp_count`, `future_timestamp_count`, `quality_status` (`PASS`/`WARN`/`CRITICAL_FAIL`), `notes`.
- **`weather_features_final`** (`PK: date, city`): `temp_mean`, `temp_max`, `temp_min`, `apparent_temp_max`, `humidity_mean`, `rain_sum_mm`, `wind_max_kmh`, `pm25_mean`, `pm10_mean`, `no2_mean`, `ozone_max`, `aqi_max`, `aqi_category`, `pm25_7d_avg`, `pm25_prev_7d_avg`, `pm25_rising_flag`, `heat_level`, `rain_flag`, `humid_flag`, `weather_obs_count`, `aq_obs_count`, `data_completeness_pct`, `temp_dod_change`, `temp_wow_change`, `pm25_dod_change`, `pm25_wow_change`, `pressure_mean_hpa`, `cloud_cover_mean_pct`, `wind_gusts_max_kmh`, `co_mean`, `so2_mean`, `dust_max`, `uv_index_max`.
- **`city_risk_scores`** (`PK: city`): `latitude`, `longitude`, `risk_score` (`INTEGER NULL`, `CHECK 0..9`), `risk_category`, `score_status` (`OK`/`INSUFFICIENT_DATA`), `score_confidence` (`High`/`Medium`/`Low`), `data_completeness_pct`, `aqi_points`, `pm25_trend_points`, `heat_points`, `rain_points`, `humidity_points`, `contributing_factors`, `aqi_max`, `pm25_mean`, `apparent_temp_max`, `rain_sum_mm`, `score_date`, `run_date`.
- **`city_score_history`** (`PK: observation_date, city`): `observation_date`, `run_date`, `city`, `risk_score`, `risk_category`, `score_status`, `score_confidence`, `data_completeness_pct`, the 5 point columns, `contributing_factors` (auto-migrated via `ensure_city_score_history_schema` without losing legacy rows).
- **`weather_dashboard_latest`** & **`weather_dashboard_top_risk_cities`** (`PK: city`): All `weather_features_final` columns joined with `latitude`, `longitude`, `risk_score`, `risk_category`, `score_status`, `score_confidence`, `contributing_factors` (`weather_dashboard_top_risk_cities` selects top 5 `WHERE score_status = 'OK'`).
- **`weather_live_readings`** (`PK: observed_at, city`, 30-day retention): `observed_at`, `weather_observed_at`, `air_quality_observed_at`, `timestamp_diff_minutes`, `is_stale_or_mismatched`, `sync_status` (`SYNCED`/`AQ_TOLERANCE_LAG`/`MISMATCHED`/`STALE`/`STALE_AND_MISMATCHED`/`MISSING_AQ`), `invalid_values_count`, `city`, all live weather & air-quality metrics (out-of-range live readings masked to `NULL`).
- **`pipeline_kpi_metrics`** (`PK: run_date, kpi_name`): `actual_value`, `target_value`, `unit`, `source_table`, `formula`, `kpi_status`.
- *(Optional analytics tables)*: **`weather_7d_forecast`** (`PK: forecast_date, city`), **`city_pm25_forecasts`** (`PK: forecast_date, city`), **`city_environmental_anomalies`** (`PK: date, city, metric_name`).

## 10. Feature Engineering Formulas & Purpose
All aggregations exclude the incomplete current `Asia/Kolkata` day (`date < ist_today()`):
- **Weather Daily Aggregates**: `temp_mean` (`AVG(temperature_2m)`), `temp_max`, `temp_min`, `apparent_temp_max`, `humidity_mean`, `rain_sum_mm` (`SUM(precipitation)` preserving all-null days as `NULL`), `wind_max_kmh`, `weather_obs_count`.
- **Air Quality Daily Aggregates**: `pm25_mean`, `pm10_mean`, `no2_mean`, `ozone_max`, `aqi_max` (`MAX(us_aqi)`), `aq_obs_count`.
- **Completeness**: `data_completeness_pct = MIN(weather_obs_count, aq_obs_count) / 24 * 100`.
- **Calendar-Aware Rolling Trends**: Reindexed to continuous daily calendar dates before computing `pm25_7d_avg` (`7-day rolling mean`, `min_periods=5`), `pm25_prev_7d_avg` (`7-day calendar shift`), `pm25_rising_flag` (`1` if `pm25_7d_avg > 1.10 * pm25_prev_7d_avg`, else `0`, `NULL` when windows unavailable).
- **Day-over-Day & Week-over-Week Deltas**: `temp_dod_change`, `temp_wow_change`, `pm25_dod_change`, `pm25_wow_change`.
- **Flags (Null-Safe)**: `heat_level` (`2` if `apparent_temp_max >= 40`, `1` if `>= 35`, `0` otherwise, `NULL` if missing); `rain_flag` (`1` if `rain_sum_mm >= 20`); `humid_flag` (`1` if `humidity_mean >= 80`).

## 11. Environmental Risk Scoring & Categories
> **Educational Disclaimer:** This `0–9` score is an educational teaching indicator based on **US AQI** (not India's National AQI / CPCB NAQI). It is **not** medical advice or an official public health alert.

- **Eligibility**: Rows must have `data_completeness_pct >= 75%` **and all 5 risk components available** (`aqi_max`, `pm25_rising_flag`, `heat_level`, `rain_flag`, `humid_flag`). Missing components remain `NULL` (never zero-filled) and missing eligibility produces `score_status = 'INSUFFICIENT_DATA'`, `risk_score = NULL`, `risk_category = 'Insufficient Data'`, `score_confidence = 'Low'`.
- **Legacy Migration**: `ensure_city_score_history_schema` derives accurate `risk_category` from historical `risk_score`, marks rows `LEGACY_MIGRATED`, and leaves `data_completeness_pct = NULL` with `score_confidence = 'Unknown'` instead of fabricating completeness.
- **Point Weights (`ScoringConfig`, 0–9)**:
  - `aqi_points` (US AQI): `<=50` → `0`; `51–100` → `1`; `101–150` → `2`; `151–200` → `3`; `>200` → `4`
  - `pm25_trend_points`: `+1` if `pm25_rising_flag == 1`
  - `heat_points`: `heat_level` (`0`, `1`, or `2`)
  - `rain_points`: `+1` if `rain_flag == 1`
  - `humidity_points`: `+1` if `humid_flag == 1`
- **Risk Categories**: `0–2` **Low**, `3–4` **Moderate**, `5–6` **High**, `7–9` **Severe**, unavailable → **Insufficient Data**.
- **Confidence**: `High` (`completeness >= 95%` + 7d PM2.5 windows + weather metrics present), `Medium` (`completeness >= 75%` + `aqi_max` present), `Low` (`INSUFFICIENT_DATA`).

## 12. Data Quality Methodology
`weather_data_quality_dag` validates `weather_raw_hourly` and `air_quality_raw_hourly` before feature engineering:
1. Validates expected `24` hourly rows per complete day across the expected `60`-day calendar window (`1,440` hours/city; detects `missing_dates_count`, `missing_observations_count`, and `completeness_pct`).
2. Counts missing/null values without converting nulls to zero.
3. Detects and preserves `(observed_at, city)` duplicate counts during both ingestion (`ingestion_duplicates_detected`) and raw validation before deduplication; also applies variable-range cleaning to live readings (`invalid_values_count`).
4. Validates numeric readings against variable-specific `VALID_RANGES` (e.g., humidity `0–100%`, temperature `-20–60°C`, US AQI `0–1000`).
5. Flags invalid or unexpected future timestamps (`> now(Asia/Kolkata)`).
6. Fails `gate_downstream_pipeline` on `CRITICAL_FAIL` (empty table, completeness `< 50%`, invalid/future timestamps `> 0`, or `< 1` city covered) so corrupted data never propagates.

**Imputation Policy**: No synthetic interpolation is injected into raw or daily weather/AQI values; genuine `0` (e.g., `0.0 mm` rain) is preserved distinctly from `NULL` (unavailable). Historical rolling windows are calendar-aligned with `min_periods=5` of 7 days so isolated 1–2 day outages remain computable while multi-day outages stay `NULL`.

## 13. KPI Definitions & Targets
Computed dynamically from PostgreSQL results in `pipeline_kpi_metrics` (reporting `NULL` with `kpi_status = 'NO_DATA'` whenever source tables are unavailable or DB verification queries fail instead of fabricating `0` or `MET`):
| KPI | Target | Source Table | Formula |
|---|---|---|---|
| `api_ingestion_success_rate_pct` | `>= 99%` | `pipeline_api_metrics` | End-to-end stage success (`http_success`, `parse_success`, `validation_success`, `db_ingestion_success`) / `COUNT(*) * 100` |
| `hourly_data_completeness_pct` | `>= 95%` | `data_quality_reports` | `AVG(completeness_pct)` against standardized `PIPELINE_HISTORICAL_DAYS` (default `90`) x `24h` calendar |
| `cities_monitored_pct` | `100%` | `city_risk_scores` | `COUNT(DISTINCT city) / 8 * 100` |
| `live_polling_interval_minutes` | `<= 15 min` | `pipeline_api_metrics` | Median delta between consecutive successful `weather_live_dag` (`weather_live`) execution timestamps |
| `live_timestamp_sync_health_pct` | `>= 95%` | `weather_live_readings` | `%` of cities with latest live reading dynamically fresh (`<= 90m` vs `NOW()`) and synchronized |
| `duplicate_database_records` | `0` | `city_score_history` + core tables | Direct PostgreSQL duplicate-key count (separated from source API payload duplicates) |
| `daily_risk_score_coverage_cities` | `8` | `city_risk_scores` | `COUNT(*) WHERE score_status = 'OK'` |
| `historical_data_coverage_days` | `90 days` (configurable) | `weather_features_final` | `MIN(COUNT(DISTINCT date))` of valid complete days (`completeness >= 75%`) within lookback window across all 8 cities |

## 14. Metabase Dashboard Documentation
Dashboard: **India Environmental Intelligence Dashboard** (27 cards, timezone `Asia/Kolkata`, 5-minute auto-refresh, 4 Field Filter dashboard parameters: `City`, `Date range`, `Environmental risk category`, `AQI category`).

- **8 KPI Summary Cards**: Total cities monitored, Avg city max daily AQI (US AQI), Highest environmental risk score, Highest-risk city, Average daily temperature (°C), Data completeness (%), API ingestion success rate (%), Latest live refresh (IST).
- **12 Analytical Visualisations**: (1) Highest-risk cities bar, (2) Latest city-wise snapshot table, (3) Historical AQI trend line, (4) Risk score breakdown stacked bar, (5) Live temperature line (latest 24h, `NOT is_stale_or_mismatched`), (6) Historical risk score line, (7) Live AQI monitoring line (latest 24h, `NOT is_stale_or_mismatched`), (8) PM2.5 vs PM10 grouped bar, (9) Temperature vs AQI scatter, (10) City-wise rainfall bar, (11) Environmental risk category distribution donut (`Low` `#2E7D32`, `Moderate` `#F9A825`, `High` `#EF6C00`, `Severe` `#C62828`, `Insufficient Data` `#78909C`), (12) City-wise weekly pollution intensity weekly SQL matrix (`week_3_ago_aqi` through `current_week_aqi`).
- **Data Quality, Geo Map & Analytics Sections**: Data quality report table, Pipeline KPI scorecard, Live timestamp sync & freshness table, Geographical India City Risk & AQI pin map, and 3 optional forecast/anomaly cards (automatically skipped by `metabase/setup_metabase.py` if `weather_forecast_analytics_dag` has not yet populated those tables).
- See [`metabase/cards.md`](metabase/cards.md) for every SQL query and Field Filter mapping, and [`metabase/setup_metabase.py`](metabase/setup_metabase.py) to create/update the dashboard idempotently via Metabase's API.

## 15. CSV Output Documentation
Every CSV is date-stamped (`YYYY-MM-DD`) and written atomically via `file_store.py`:
- `data/raw/weather_raw_<date>.csv` — Hourly weather history
- `data/raw/airquality_raw_<date>.csv` — Hourly air-quality history
- `data/quality/data_quality_report_<date>.csv` — Per-city & dataset DQ report + 7d API success rate
- `data/features/weather_features_<date>.csv` — Daily engineered features (`weather_features_final`)
- `data/scores/city_scores_<date>.csv` — Latest city risk scores & contributing factors
- `data/scores/city_score_history_<date>.csv` — Historical daily risk scores across all eligible days
- `data/dashboard/weather_dashboard_latest_<date>.csv` — Latest city snapshot + risk scores
- `data/dashboard/weather_dashboard_top_risk_<date>.csv` — Top 5 highest-risk cities
- `data/live/weather_live_<date>.csv` — All intraday 15-minute live readings for the latest IST day
- `data/kpis/pipeline_kpis_<date>.csv` — Actual vs. target KPI scorecard
- `data/analytics/weather_7d_forecast_<date>.csv` — *(Optional)* 7-day daily weather forecast
- `data/analytics/pm25_forecasts_<date>.csv` — *(Optional)* Next-day Ridge PM2.5 forecast vs. baselines
- `data/analytics/environmental_anomalies_<date>.csv` — *(Optional)* Detected MAD z-score anomalies

## 16. Optional Advanced Analytics
`weather_forecast_analytics_dag` runs independently at `06:30 IST` (`0 1 * * *`) so any failure never affects the mandatory pipeline:
- **7-Day Weather Forecast**: Fetches daily forecast variables from Open-Meteo (`weather_7d_forecast`, `is_forecast=True`).
- **Lightweight ML PM2.5 Forecast**: Evaluates pure-NumPy Ridge Regression (`alpha` in `1, 5, 20, 50, 100`) alongside Persistence, 7-day Moving Average, and Damped Persistence strictly on a chronological validation split (`val_rows`) after calendar reindexing and filtering incomplete days (`< 75%` completeness), refits the city-specific winning model on the development window, and evaluates once on an untouched 25% test holdout (`city_pm25_forecasts`). *Limitation: trained on 90 days per city without multi-year seasonal cycles.*
- **Anomaly Detection**: Shifted 21-day rolling Median/MAD z-score flagging (`|z| >= 2.5` with variable-specific scale floors) on `pm25_mean`, `aqi_max`, `temp_max`, and `dust_max` (`city_environmental_anomalies`).

## 17. Installation & Docker Configuration (Windows / macOS / Linux)

### 1. Create `.env` and Generate Secrets
**Windows PowerShell:**
```powershell
cd weather-pipeline-simple
Copy-Item .env.example .env
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

**macOS / Linux:**
```bash
cd weather-pipeline-simple
cp .env.example .env
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```
Update `.env` with strong values for `POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `METABASE_ANALYTICS_PASSWORD`, and paste the generated `AIRFLOW_FERNET_KEY`.

**Linux / Codespaces directory permissions (UID 50000 for Airflow + runner/user read access):**
```bash
mkdir -p logs data data/raw data/quality data/features data/scores data/dashboard data/live data/kpis data/analytics
sudo chown -R "50000:$(id -g)" logs data
sudo chmod -R ug+rwX,o+rX logs data
sudo find logs data -type d -exec chmod g+s {} +
```

### 2. Verify Metabase Tag & Start Stack
> **Metabase Image Tag Note:** `docker-compose.yml` uses `metabase/metabase:v0.50.32`. Run `docker pull metabase/metabase:v0.50.32` first and replace the tag in `docker-compose.yml` with a valid Metabase release tag if the pull fails.

```bash
docker compose up --build -d
docker compose ps
```
All ports are bound to `127.0.0.1` for security:
- **Web Platform UI (Next.js)**: `http://127.0.0.1:3001` (Pages: `/`, `/overview`, `/live-weather`, `/air-quality`, `/map`, `/compare`, `/history`, `/risk`, `/forecasts`, `/quality`, `/pipeline`, `/metabase`, `/about`)
- **Backend REST API (FastAPI)**: `http://127.0.0.1:8000` (Endpoints: `/api/v1/health`, `/api/v1/readiness`, `/overview`, `/weather/live`, `/air-quality`, `/cities`, `/cities/{city}`, `/compare`, `/history`, `/risk`, `/forecasts`, `/quality`, `/pipeline`)
- **Airflow UI**: `http://127.0.0.1:8081`
- **Metabase UI**: `http://127.0.0.1:3000`
- **PostgreSQL**: `127.0.0.1:5433`

### 3. Run Pipelines & Provision Metabase (Idempotently, Without Data Loss)
1. In Airflow (`http://127.0.0.1:8081`), trigger `weather_master_pipeline_dag` and wait for ingestion → data quality → features → scoring to complete.
2. Trigger `weather_live_dag` once (or wait 15 minutes) for `weather_live_readings`.
3. In Metabase (`http://127.0.0.1:3000`), complete initial admin setup (first run only), ensure `METABASE_EMAIL` and `METABASE_PASSWORD` are in `.env`, then run:
   ```powershell
   # Recommended Docker Compose one-shot provisioning (persists discovered dashboard ID):
   docker compose --profile provision run --rm metabase-provision

   # Or directly on the host:
   python metabase/setup_metabase.py
   ```
   `setup_metabase.py` waits for Metabase health, verifies PostgreSQL analytical readiness & `metabase_ro`, upserts all 27 cards and 4 Field Filters, verifies every card query, persists the discovered dashboard ID atomically (`0o644`) to `runtime/metabase/dashboard_metadata.json` (`10003:10003`, mounted `:ro` into `backend` user `10001`) and `weather_pipeline_db.metabase_dashboard_metadata`, and reports `{METABASE_PUBLIC_URL}/dashboard/<id>#refresh=300`. Note: `METABASE_AUTO_PROVISION` was removed so provisioning is always explicit and never creates circular startup dependencies.
4. Open `http://127.0.0.1:3001/metabase` and click **Open Environmental Intelligence Dashboard** (opens the authenticated dashboard in a new tab; cross-origin embedding is intentionally disabled by Metabase's `X-Frame-Options: DENY` and `frame-ancestors 'none'` security headers).

## 18. Testing & CI Instructions
```bash
cd weather-pipeline-simple
# 1. Pipeline unit & regression suite (works offline)
python -m unittest discover -s tests -p "test_pipeline.py" -v

# 2. FastAPI backend unit tests (mocked read-only DB)
python -m unittest discover -s backend/tests -v

# 3. Frontend security audit, ESLint 9, TypeScript & Next.js 16 build (Node.js 24 LTS)
cd frontend && npm ci && npm audit --omit=dev --audit-level=high && npm audit --audit-level=high && npm run lint && npm run typecheck && npm run build && cd ..

# 4. Live Open-Meteo API integration tests
RUN_LIVE_API_TESTS=1 python -m unittest discover -s tests -p "test_integration_api.py" -v

# 5. Live deployment, Master DAG trigger-chain, Metabase & FastAPI verification
# Set PIPELINE_CI_MODE=true in .env to disable cron triggers during manual testing.
MASTER_DAG_RUN_ID=ci__local__1
docker exec airflow-scheduler airflow dags trigger --run-id "$MASTER_DAG_RUN_ID" weather_master_pipeline_dag
RUN_DEPLOYMENT_TESTS=1 RUN_MASTER_DAG_TEST=1 MASTER_DAG_RUN_ID="$MASTER_DAG_RUN_ID" BACKEND_URL=http://127.0.0.1:8000 python -m unittest discover -s tests -p "test_integration_deployment.py" -v

# 6. Automated browser screenshot + theme/mobile/Metabase refresh checks
python -m pip install playwright
python -m playwright install chromium
python scripts/capture_platform_screenshots.py
```
The master run ID used by the trigger and integration test must match exactly; use a unique value for each run.
GitHub Actions (`.github/workflows/tests.yml`) runs all five test jobs only on pushes to `main` and manual `workflow_dispatch`; active verification runs are serialized rather than canceled. CI sets `PIPELINE_CI_MODE=true`, disabling only the master, live and forecast cron schedules while leaving DAGs unpaused for explicit test triggers. The jobs are (1) `unit-tests` on Python 3.11 with Apache Airflow 2.9.2 (`constraints-3.11.txt`) plus `pip-audit` enforced against `security/airflow_audit_exceptions.json` via `scripts/check_airflow_pip_audit.py` (`airflow-pip-audit.json` artifact), (2) `backend-and-frontend-tests` running `pip-audit -r backend/requirements.txt` (`backend-pip-audit.json` artifact), `backend/tests`, and **Node.js 24 LTS** `npm ci`, `npm audit --omit=dev --audit-level=high`, `npm audit --audit-level=high` (`npm-audit-report.json`), `npm run lint`, `npm run typecheck`, and `npm run build` in `frontend/`, (3) `postgres-integration-tests` against a real `postgres:15-alpine` service container (`test_integration_postgres.py`), (4) `live-api-integration-tests` (`test_integration_api.py`), and (5) `docker-compose-deployment` starting the complete Compose stack (with `runtime/metabase` owned by `10003:10003`), verifying scheduler & Metabase health, executing `weather_master_pipeline_dag`, running `docker compose --profile provision run --rm metabase-provision`, scanning all 6 container images with SHA-pinned `aquasecurity/trivy-action` (`v0.36.0`, generating all 6 JSON audit artifacts before failing on fixable HIGH/CRITICAL CVEs in `weather-web-frontend:1.0.0`, `weather-api-backend:1.0.0`, and `weather-metabase-provision:1.0.0`), and running `capture_platform_screenshots.py` + `test_integration_deployment.py`. Official workflow actions are SHA-pinned to Node 24-compatible releases (`checkout@v7.0.1`, `setup-node@v7.2.0`, `setup-python@v7.1.0`, `upload-artifact@v7.0.2`). Dependabot alerts are configured in `.github/dependabot.yml` with `open-pull-requests-limit: 0` (preserving single-`main`-branch governance). In `scripts/capture_platform_screenshots.py`, `_is_metabase_asset_fallback_csp_event` validates Metabase `v0.50.32`'s 5 expected inline fallback CSP console notices strictly when all 5 `/app/dist/*.js` bundles return HTTP 2xx, leaving strict CSP (`script-src 'self'`) intact without `unsafe-inline` or `unsafe-eval`. Master run deadline defaults to 30 minutes, each child trigger to 20 minutes, and the complete deployment job to 60 minutes. Playwright verifies actual five-minute dashboard refresh requests, `/metabase` Hub discovery, and new-tab dashboard navigation, uploading its report and fresh screenshots to a run/attempt-specific artifact directory. For historical runtime evidence and committed documentation screenshots, see [`docs/EXECUTION_REPORT.md`](docs/EXECUTION_REPORT.md) and [`docs/screenshots/`](docs/screenshots/).

## 19. Troubleshooting & Local Recovery Guide (Non-Destructive)
- **Blank Metabase Iframe / Cross-Origin Embedding**: Metabase `v0.50.32` enforces `X-Frame-Options: DENY` and `Content-Security-Policy: frame-ancestors 'none'`. Use the **Open Environmental Intelligence Dashboard** button on `http://127.0.0.1:3001/metabase` to launch the dynamically discovered URL (`http://127.0.0.1:3000/dashboard/<id>#refresh=300`) in a new browser tab.
- **Missing or Deleted Metabase Dashboard / Stale Dashboard ID**: Restore idempotently without deleting PostgreSQL or Metabase volumes:
  ```powershell
  docker compose --profile provision run --rm metabase-provision
  ```
- **Expired Authentication / Missing Credentials in `/metabase`**: Verify `METABASE_EMAIL` and `METABASE_PASSWORD` in `.env`, sign in once at `http://127.0.0.1:3000`, and click **Refresh Status** in `/metabase`.
- **Restarting Services Without Losing Data**: Run `docker compose up -d` (never run `docker compose down -v`, `docker volume prune`, or `docker system prune --volumes` on a stateful local environment).
- **Security Audits (`pip-audit` & Trivy)**:
  ```powershell
  python -m pip_audit -r backend/requirements.txt --format json --output backend-pip-audit.json
  trivy image --severity HIGH,CRITICAL --format json --output frontend-container-audit.json weather-web-frontend:1.0.0
  ```
- **Open-Meteo HTTP 429 / Transient Failure**: `fetch_open_meteo_with_metrics` makes at most three total HTTP attempts with exponential backoff, jitter and a bounded `Retry-After` delay. Wait a few minutes before re-triggering if rate-limited.
- **Empty Metabase Tables**: Run `weather_master_pipeline_dag` and `weather_live_dag` first, then run `docker compose --profile provision run --rm metabase-provision`.
- **Metabase Pull Fails**: Run `docker pull metabase/metabase:v0.50.32`; if unavailable, update the tag in `docker-compose.yml`.
- **Docker Compose Fails on Missing Env Vars**: Ensure `.env` exists and `POSTGRES_USER`, `POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, and `AIRFLOW_FERNET_KEY` are set.
- **Linux Permission Denied in `logs/`**: Run `sudo chown -R 50000:0 logs data` and `chmod -R u+rwX,g+rwX logs data`.

## 20. Limitations & Future Scope
- **Limitations**: Open-Meteo provides gridded numerical model estimates rather than physical ground-station sensors; 15-minute live ingestion is micro-batch polling rather than push streaming; US AQI differs from India's CPCB NAQI; single-call historical lookback is bounded to `14–92` days (`PIPELINE_HISTORICAL_DAYS`, default `90`) because Open-Meteo `/v1/forecast` rejects `past_days > 93`; Ridge PM2.5 forecasting uses 90 days of history without multi-year seasonality; `0–9` scores are educational indicators only; frontend retains `recharts@2.15.4` (2.x React 19 compatibility without v3 chart API rewrites) and `eslint@9.39.5` (required by `eslint-plugin-react` until ESLint 10 support lands), both with 0 `npm audit` vulnerabilities.
- **Future Scope**: Integrate CPCB ground-station feeds, compute official India NAQI sub-indices, extend lookback beyond 92 days via Open-Meteo Historical Weather Archive API backfill, and migrate charts to Recharts v3 once stable.

## 21. API Attribution & Licensing
Weather and air-quality data by [Open-Meteo.com](https://open-meteo.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## 22. Assignment Requirements Mapping
| Academic Requirement | Project Implementation |
|---|---|
| 1. Appropriate APIs (batch, stream, or both) | Open-Meteo Weather & Air Quality APIs using **BOTH** configurable `90`-day daily batch (`weather_ingestion_dag`) and 15-minute micro-batch polling (`weather_live_dag`) |
| 2. Minimum 3 Airflow DAGs | **7 DAGs** (`weather_master_pipeline_dag`, `weather_ingestion_dag`, `weather_data_quality_dag`, `weather_features_dag`, `weather_scoring_dag`, `weather_live_dag`, and optional `weather_forecast_analytics_dag`) |
| 3. Minimum 3 meaningful CSV outputs | **13 CSV output types** across `raw/`, `quality/`, `features/`, `scores/`, `dashboard/`, `live/`, `kpis/`, and `analytics/` |
| 4. Compulsory Metabase dashboard | **India Environmental Intelligence Dashboard** with 8 KPI cards, 12 analytical charts, 3 DQ/KPI/sync cards, Geo map, 3 optional analytics cards, and 4 Field Filters (`metabase/setup_metabase.py` & `metabase/cards.md`) |
