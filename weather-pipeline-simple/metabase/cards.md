# Metabase Cards — India Environmental Intelligence Dashboard

- **Dashboard Name**: `India Environmental Intelligence Dashboard`
- **Database Connection**: PostgreSQL (`host: postgres`, `port: 5432`, `database: weather_pipeline_db`, user: `metabase_ro` read-only analytics account)
- **Report Timezone**: `Asia/Kolkata`
- **Auto-refresh**: `5 minutes`
- **Dashboard Filters**: `City` (`string/=`), `Date range` (`date/all-options`), `Environmental risk category` (`string/=`), `AQI category` (`string/=`)

> **Important:** Every `{{city}}`, `{{date_range}}`, `{{risk_category}}`, and `{{aqi_category}}` template tag **must** be configured as a **Field Filter** (`type: dimension`), mapped to the matching column on that card's own table.

---

## KPI Summary Cards (8 Cards)

1. **KPI: Total cities monitored** (`scalar`):
   ```sql
   SELECT COUNT(DISTINCT city) AS total_cities FROM weather_dashboard_latest;
   ```
2. **KPI: Avg city max daily AQI (US AQI)** (`scalar`):
   ```sql
   SELECT ROUND(AVG(aqi_max)::numeric, 1) AS avg_max_daily_aqi
   FROM weather_dashboard_latest
   WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]];
   ```
3. **KPI: Highest environmental risk score** (`scalar`):
   ```sql
   SELECT MAX(risk_score) AS max_risk_score
   FROM weather_dashboard_latest
   WHERE score_status = 'OK';
   ```
4. **KPI: Highest-risk city** (`scalar`):
   ```sql
   SELECT city FROM weather_dashboard_latest
   WHERE score_status = 'OK'
   ORDER BY risk_score DESC, aqi_max DESC NULLS LAST, city
   LIMIT 1;
   ```
5. **KPI: Average daily temperature (°C)** (`scalar`):
   ```sql
   SELECT ROUND(AVG(temp_mean)::numeric, 1) AS avg_temp_c
   FROM weather_dashboard_latest
   WHERE 1=1 [[AND {{city}}]];
   ```
6. **KPI: Data completeness (%)** (`scalar`):
   ```sql
   SELECT ROUND(AVG(completeness_pct)::numeric, 1) AS completeness_pct
   FROM data_quality_reports
   WHERE report_date = (SELECT MAX(report_date) FROM data_quality_reports);
   ```
7. **KPI: API ingestion success rate (%)** (`scalar`):
   ```sql
   SELECT ROUND(actual_value::numeric, 1) AS api_success_pct
   FROM pipeline_kpi_metrics
   WHERE kpi_name = 'api_ingestion_success_rate_pct'
   ORDER BY run_date DESC LIMIT 1;
   ```
8. **KPI: Latest live refresh (IST)** (`scalar`):
   ```sql
   SELECT CASE
              WHEN MAX(observed_at) IS NULL THEN 'NO DATA'
              WHEN MAX(observed_at) >= NOW() - INTERVAL '90 minutes'
              THEN TO_CHAR(MAX(observed_at) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI "IST (FRESH)"')
              ELSE TO_CHAR(MAX(observed_at) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI "IST (STALE)"')
          END AS latest_refresh_ist
   FROM weather_live_readings;
   ```

---

## Analytical Visualisations (12 Cards)

### 1. Highest-risk cities (`bar`)
- **Filter mapping**: None.
```sql
SELECT city, risk_score, aqi_max, risk_category
FROM weather_dashboard_top_risk_cities
ORDER BY risk_score DESC, aqi_max DESC NULLS LAST, city;
```

### 2. Latest city-wise snapshot (`table`)
- **Filter mapping**: `{{city}}` -> `weather_dashboard_latest.city`, `{{risk_category}}` -> `weather_dashboard_latest.risk_category`, `{{aqi_category}}` -> `weather_dashboard_latest.aqi_category`.
```sql
SELECT city, date AS observation_date,
       CASE WHEN date >= ((NOW() AT TIME ZONE 'Asia/Kolkata')::date - 1) THEN 'CURRENT' ELSE 'STALE' END AS data_freshness,
       ROUND(temp_mean::numeric, 1) AS temp_mean_c,
       ROUND(apparent_temp_max::numeric, 1) AS feels_like_max_c,
       ROUND(rain_sum_mm::numeric, 1) AS rain_mm,
       ROUND(pm25_mean::numeric, 1) AS pm25_ug_m3,
       ROUND(aqi_max::numeric, 0) AS us_aqi_max,
       aqi_category, risk_score, risk_category,
       data_completeness_pct, score_confidence
FROM weather_dashboard_latest
WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]]
ORDER BY risk_score DESC NULLS LAST, city;
```

### 3. Historical AQI trend (US AQI) (`line`)
- **Filter mapping**: `{{city}}` -> `weather_features_final.city`, `{{date_range}}` -> `weather_features_final.date`, `{{aqi_category}}` -> `weather_features_final.aqi_category`.
```sql
SELECT date, city, aqi_max
FROM weather_features_final
WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{aqi_category}}]]
ORDER BY date, city;
```

### 4. Risk score breakdown (`bar`, stacked)
- **Filter mapping**: `{{city}}` -> `city_risk_scores.city`, `{{risk_category}}` -> `city_risk_scores.risk_category`.
```sql
SELECT city, aqi_points, pm25_trend_points, heat_points,
       rain_points, humidity_points
FROM city_risk_scores
WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]]
ORDER BY risk_score DESC NULLS LAST, city;
```

### 5. Live temperature (°C, last 24h) (`line`)
- **Filter mapping**: `{{city}}` -> `weather_live_readings.city`.
```sql
SELECT observed_at, city, temperature_2m
FROM weather_live_readings
WHERE observed_at >= NOW() - INTERVAL '24 hours'
  AND NOT is_stale_or_mismatched
  AND temperature_2m IS NOT NULL
  [[AND {{city}}]]
ORDER BY observed_at, city;
```

### 6. Historical risk score (`line`)
- **Filter mapping**: `{{city}}` -> `city_score_history.city`, `{{date_range}}` -> `city_score_history.observation_date`, `{{risk_category}}` -> `city_score_history.risk_category`.
```sql
SELECT observation_date, city, risk_score
FROM city_score_history
WHERE score_status = 'OK'
  [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{risk_category}}]]
ORDER BY observation_date, city;
```

### 7. Live AQI monitoring (US AQI, last 24h) (`line`)
- **Filter mapping**: `{{city}}` -> `weather_live_readings.city`.
```sql
SELECT observed_at, city, us_aqi
FROM weather_live_readings
WHERE observed_at >= NOW() - INTERVAL '24 hours'
  AND NOT is_stale_or_mismatched
  AND us_aqi IS NOT NULL
  [[AND {{city}}]]
ORDER BY observed_at, city;
```

### 8. PM2.5 and PM10 comparison (µg/m³) (`bar`, grouped)
- **Filter mapping**: `{{city}}` -> `weather_dashboard_latest.city`, `{{risk_category}}` -> `weather_dashboard_latest.risk_category`, `{{aqi_category}}` -> `weather_dashboard_latest.aqi_category`.
```sql
SELECT city, ROUND(pm25_mean::numeric, 1) AS pm25_ug_m3,
       ROUND(pm10_mean::numeric, 1) AS pm10_ug_m3
FROM weather_dashboard_latest
WHERE 1=1 [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]]
ORDER BY pm25_mean DESC NULLS LAST, city;
```

### 9. Temperature vs AQI relationship (`scatter`)
- **Filter mapping**: `{{city}}` -> `weather_features_final.city`, `{{date_range}}` -> `weather_features_final.date`, `{{aqi_category}}` -> `weather_features_final.aqi_category`.
```sql
SELECT temp_mean, aqi_max, city
FROM weather_features_final
WHERE temp_mean IS NOT NULL AND aqi_max IS NOT NULL
  [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{aqi_category}}]];
```

### 10. City-wise rainfall comparison (mm) (`bar`)
- **Filter mapping**: `{{city}}` -> `weather_features_final.city`, `{{date_range}}` -> `weather_features_final.date`.
```sql
SELECT city, ROUND(COALESCE(SUM(rain_sum_mm), 0)::numeric, 1) AS total_rainfall_mm
FROM weather_features_final
WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]]
GROUP BY city
ORDER BY total_rainfall_mm DESC, city;
```

### 11. Environmental risk category distribution (`pie` / donut)
- **Colors**: Low `#2E7D32`, Moderate `#F9A825`, High `#EF6C00`, Severe `#C62828`, Insufficient Data `#78909C`.
- **Filter mapping**: `{{city}}` -> `weather_dashboard_latest.city`, `{{aqi_category}}` -> `weather_dashboard_latest.aqi_category`.
```sql
SELECT risk_category, COUNT(*) AS city_count
FROM weather_dashboard_latest
WHERE 1=1 [[AND {{city}}]] [[AND {{aqi_category}}]]
GROUP BY risk_category
ORDER BY city_count DESC;
```

### 12. City-wise weekly pollution intensity (`table` weekly matrix)
- **Filter mapping**: `{{city}}` -> `weather_features_final.city`, `{{date_range}}` -> `weather_features_final.date`, `{{aqi_category}}` -> `weather_features_final.aqi_category`.
```sql
WITH weekly_anchor AS (
    SELECT DATE_TRUNC('week', MAX(date))::date AS current_week
    FROM weather_features_final
)
SELECT weather_features_final.city,
       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week - INTERVAL '21 days' THEN weather_features_final.aqi_max END)::numeric, 1) AS week_3_ago_aqi,
       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week - INTERVAL '14 days' THEN weather_features_final.aqi_max END)::numeric, 1) AS week_2_ago_aqi,
       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week - INTERVAL '7 days' THEN weather_features_final.aqi_max END)::numeric, 1) AS last_week_aqi,
       ROUND(AVG(CASE WHEN DATE_TRUNC('week', weather_features_final.date)::date = weekly_anchor.current_week THEN weather_features_final.aqi_max END)::numeric, 1) AS current_week_aqi,
       ROUND(AVG(weather_features_final.aqi_max)::numeric, 1) AS overall_avg_max_us_aqi
FROM weather_features_final
CROSS JOIN weekly_anchor
WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]] [[AND {{aqi_category}}]]
GROUP BY weather_features_final.city
ORDER BY overall_avg_max_us_aqi DESC NULLS LAST, weather_features_final.city;
```

---

## Data Quality & Pipeline Performance Section (3 Cards)

### DQ-1. Data quality report by city & dataset (`table`)
- **Filter mapping**: `{{city}}` -> `data_quality_reports.city`, `{{date_range}}` -> `data_quality_reports.report_date`.
```sql
SELECT report_date, dataset_name, city, completeness_pct,
       missing_values_count, missing_dates_count, missing_observations_count,
       duplicate_records_count, ingestion_duplicates_detected,
       out_of_range_count, quality_status, notes
FROM data_quality_reports
WHERE 1=1 [[AND {{city}}]] [[AND {{date_range}}]]
ORDER BY report_date DESC, dataset_name, city;
```

### DQ-2. Pipeline KPI scorecard (actual vs target) (`table`)
- **Filter mapping**: None.
```sql
SELECT run_date, kpi_name, actual_value, target_value, unit, kpi_status, source_table
FROM pipeline_kpi_metrics
WHERE run_date = (SELECT MAX(run_date) FROM pipeline_kpi_metrics)
ORDER BY kpi_name;
```

### DQ-3. Live timestamp sync & freshness (`table`)
- **Filter mapping**: `{{city}}` -> `weather_live_readings.city`.
```sql
SELECT DISTINCT ON (city) city,
       weather_observed_at AT TIME ZONE 'Asia/Kolkata' AS weather_ist,
       air_quality_observed_at AT TIME ZONE 'Asia/Kolkata' AS aq_ist,
       timestamp_diff_minutes,
       ROUND(EXTRACT(EPOCH FROM (NOW() - observed_at)) / 60.0, 1) AS age_minutes,
       CASE
           WHEN observed_at < NOW() - INTERVAL '90 minutes' THEN 'STALE'
           WHEN is_stale_or_mismatched THEN sync_status
           ELSE 'FRESH'
       END AS dynamic_freshness,
       sync_status, is_stale_or_mismatched, invalid_values_count
FROM weather_live_readings
WHERE 1=1 [[AND {{city}}]]
ORDER BY city, observed_at DESC;
```

---

## Geographical Map & Forecast / Anomaly Analytics Section (4 Cards)

### Geo-1. India City Risk & AQI Map (`map` / pin)
- **Filter mapping**: `{{city}}` -> `weather_dashboard_latest.city`, `{{risk_category}}` -> `weather_dashboard_latest.risk_category`, `{{aqi_category}}` -> `weather_dashboard_latest.aqi_category`.
```sql
SELECT city, latitude, longitude, risk_score, risk_category,
       ROUND(aqi_max::numeric, 0) AS us_aqi_max,
       ROUND(pm25_mean::numeric, 1) AS pm25_ug_m3,
       ROUND(temp_mean::numeric, 1) AS temp_mean_c
FROM weather_dashboard_latest
WHERE latitude IS NOT NULL AND longitude IS NOT NULL
  [[AND {{city}}]] [[AND {{risk_category}}]] [[AND {{aqi_category}}]];
```

### A-1. 7-day temperature forecast (°C) (`line`)
```sql
SELECT forecast_date, city, temperature_2m_max
FROM weather_7d_forecast
ORDER BY forecast_date, city;
```

### A-2. Next-day PM2.5 ML forecast vs baseline (`table`)
```sql
SELECT forecast_date, city, predicted_pm25, persistence_baseline_pm25,
       model_name, validation_mae, model_mae, baseline_mae, baseline_7d_mae, beats_baseline
FROM city_pm25_forecasts
WHERE forecast_date = (SELECT MAX(forecast_date) FROM city_pm25_forecasts)
ORDER BY predicted_pm25 DESC;
```

### A-3. Environmental anomalies (MAD z-score) (`table`)
```sql
SELECT date, city, metric_name, observed_value, baseline_mean,
       z_score, anomaly_direction
FROM city_environmental_anomalies
ORDER BY date DESC, ABS(z_score) DESC
LIMIT 50;
```
