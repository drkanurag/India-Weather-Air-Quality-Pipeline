# Pipeline Execution & Deployment Verification Report

Recorded from the live Docker Compose stack (`weather-airflow-simple:2.9.2`, `postgres:15-alpine`, `metabase/metabase:v0.50.32`) against live Open-Meteo Weather and Air Quality APIs on `2026-12-11` (`Asia/Kolkata`).

## 1. Docker Compose Stack & Image Verification
- `postgres` (`postgres:15-alpine`): Healthy (`127.0.0.1:5433->5432`)
- `airflow-webserver` (`weather-airflow-simple:2.9.2`): Healthy (`127.0.0.1:8081->8080`, `metadatabase=healthy`, `scheduler=healthy`)
- `airflow-scheduler` (`weather-airflow-simple:2.9.2`): Active (`LocalExecutor`)
- `metabase` (`metabase/metabase:v0.50.32`): Healthy (`127.0.0.1:3000->3000`, `{"status":"ok"}`, `report-timezone=Asia/Kolkata`)

## 2. Live Pipeline Execution Reports (`pipeline_execution_reports`)
| Timestamp (IST) | DAG ID | Task ID | Status | Records Processed | Details |
|---|---|---|---|---:|---|
| 2026-12-11 02:13:10 | `weather_forecast_analytics_dag` | `export_analytics_csv` | `SUCCESS` | 333 | `forecast_7d=56 pm25_ml=8 anomalies=269` |
| 2026-12-11 02:09:01 | `weather_scoring_dag` | `load_and_export` | `SUCCESS` | 728 | `scores=8 history=720 kpis=8` |
| 2026-12-11 02:08:26 | `weather_features_dag` | `load_and_export` | `SUCCESS` | 720 | `distinct_dates=90 cities=8` |
| 2026-12-11 02:07:52 | `weather_data_quality_dag` | `evaluate_api_and_build_report` | `SUCCESS` | 16 | `weather=PASS aq=PASS api_7d_pct=100.0` |
| 2026-12-11 02:07:27 | `weather_ingestion_dag` | `load_to_postgres` | `SUCCESS` | 34,608 | `weather_rows=17304 aq_rows=17304 source_dups=0` |
| 2026-12-11 02:07:24 | `weather_live_dag` | `append_to_postgres` | `SUCCESS` | 8 | `stale_or_mismatched=0` |

## 3. Measured Technical KPIs (`pipeline_kpi_metrics`)
| KPI | Actual Value | Target Value | Status |
|---|---:|---:|---|
| `api_ingestion_success_rate_pct` | 100.0 | >= 99.0 | `MET` |
| `hourly_data_completeness_pct` | 100.0 | >= 95.0 | `MET` |
| `cities_monitored_pct` | 100.0 | 100.0 | `MET` |
| `live_polling_interval_minutes` | 4.59 | <= 15.0 | `MET` |
| `live_timestamp_sync_health_pct` | 100.0 | >= 95.0 | `MET` |
| `duplicate_database_records` | 0.0 | 0.0 | `MET` |
| `daily_risk_score_coverage_cities` | 8.0 | 8.0 | `MET` |
| `historical_data_coverage_days` | 90.0 | 90.0 | `MET` |

## 4. City Risk Scores & ML Baseline Benchmark (`city_risk_scores`, `city_pm25_forecasts`)
| City | Risk Score (0–9) | Risk Category | Completeness (%) | Predicted Next PM2.5 | Persistence Baseline | Ridge MAE | Persistence MAE | Beats Baseline |
|---|---:|---|---:|---:|---:|---:|---:|---|
| Kolkata | 5 | High | 100.0 | 109.44 | 121.41 | 22.67 | 23.49 | `True` |
| Mumbai | 5 | High | 100.0 | 57.06 | 57.66 | 13.27 | 12.34 | `False` |
| Chennai | 3 | Moderate | 100.0 | 37.14 | 38.04 | 22.83 | 8.59 | `False` |
| Delhi | 3 | Moderate | 100.0 | 78.00 | 58.09 | 27.25 | 22.77 | `False` |
| Hyderabad | 3 | Moderate | 100.0 | 48.30 | 49.19 | 8.28 | 8.45 | `True` |
| Ahmedabad | 2 | Low | 100.0 | 48.51 | 50.17 | 11.60 | 7.71 | `False` |
| Bengaluru | 2 | Low | 100.0 | 26.70 | 27.98 | 10.42 | 7.87 | `False` |
| Pune | 2 | Low | 100.0 | 47.85 | 52.77 | 7.74 | 8.68 | `True` |

## 5. All 13 Verified CSV Output Files (`data/`)
| Category | CSV File | Size (Bytes) |
|---|---|---:|
| Raw Weather | `raw/weather_raw_2026-12-11.csv` | 1,198,561 |
| Raw Air Quality | `raw/airquality_raw_2026-12-11.csv` | 1,332,673 |
| Data Quality | `quality/data_quality_report_2026-12-11.csv` | 1,792 |
| Daily Features | `features/weather_features_2026-12-11.csv` | 254,637 |
| Risk Scores | `scores/city_scores_2026-12-11.csv` | 1,270 |
| Score History | `scores/city_score_history_2026-12-11.csv` | 68,588 |
| Dashboard Snapshot | `dashboard/weather_dashboard_latest_2026-12-11.csv` | 3,781 |
| Top Risk Cities | `dashboard/weather_dashboard_top_risk_2026-12-11.csv` | 2,548 |
| Technical KPIs | `kpis/pipeline_kpis_2026-12-11.csv` | 1,315 |
| Live Readings | `live/weather_live_2026-12-11.csv` | 5,062 |
| 7d Forecast *(Optional)* | `analytics/weather_7d_forecast_2026-12-11.csv` | 5,544 |
| ML PM2.5 Forecast *(Optional)* | `analytics/pm25_forecasts_2026-12-11.csv` | 1,177 |
| MAD Anomalies *(Optional)* | `analytics/environmental_anomalies_2026-12-11.csv` | 14,452 |

## 6. Screenshot Capture Status
Browser UI screenshots could not be captured automatically from this environment because Chrome DevTools remote debugging (`chrome://inspect/#remote-debugging`) is not enabled on the host browser and Playwright/Selenium are not installed. All 27 Metabase dashboard cards and dashboard Field Filters were verified directly against the live Metabase v0.50.32 REST API (`/api/card/<id>/query` and `/api/dashboard/2/dashcard/<dc_id>/card/<cid>/query`).
