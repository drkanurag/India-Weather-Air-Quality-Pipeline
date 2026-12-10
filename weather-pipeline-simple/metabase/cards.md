# Metabase Cards — India Weather and Air Quality Daily

- **Dashboard Name**: `India Weather and Air Quality Daily`
- **Database Connection**: PostgreSQL (`host: postgres`, `port: 5432`, `database: weather_pipeline_db`)
- **Report Timezone**: `Asia/Kolkata`
- **Auto-refresh**: `5 minutes`
- **Dashboard Filters**: `City` (`string/=`) and `Date range` (`date/all-options`)

> **Important:** Every `{{city}}` and `{{date_range}}` template tag in Metabase native SQL queries **must** be configured as a **Field Filter** (`type: dimension`), mapped to the matching column of that card's own table.

## 1. Highest-risk cities
- **Visualization**: Bar
- **Table**: `weather_dashboard_top_risk_cities`
- **Fields**: `city` (X-axis) vs `risk_score` (Y-axis)
- **Filter mapping**: None (no Field Filter variables used).
- **SQL**:
```sql
SELECT city, risk_score, aqi_max, aqi_category, apparent_temp_max, rain_sum_mm
FROM weather_dashboard_top_risk_cities
ORDER BY risk_score DESC, city;
```

## 2. Latest snapshot
- **Visualization**: Table
- **Table**: `weather_dashboard_latest`
- **Fields**: `city`, `temp_mean`, `apparent_temp_max`, `rain_sum_mm`, `pm25_mean`, `aqi_max`, `aqi_category`, `risk_score`
- **Filter mapping**: `{{city}}` must be a **Field Filter** mapped to `weather_dashboard_latest.city` (`string/=`).
- **SQL**:
```sql
SELECT city, temp_mean, apparent_temp_max, rain_sum_mm,
       pm25_mean, aqi_max, aqi_category, risk_score
FROM weather_dashboard_latest
WHERE 1=1 [[AND {{city}}]]
ORDER BY risk_score DESC, city;
```

## 3. AQI trend
- **Visualization**: Line
- **Table**: `weather_features_final`
- **Fields**: `date` (X-axis), `aqi_max` (Y-axis), series by `city`
- **Filter mapping**: `{{city}}` must be a **Field Filter** mapped to `weather_features_final.city` (`string/=`), and `{{date_range}}` must be a **Field Filter** mapped to `weather_features_final.date` (`date/all-options`).
- **SQL**:
```sql
SELECT date, city, aqi_max
FROM weather_features_final
WHERE 1=1
  [[AND {{city}}]]
  [[AND {{date_range}}]]
ORDER BY date, city;
```

## 4. Risk score breakdown
- **Visualization**: Stacked bar
- **Table**: `city_risk_scores`
- **Fields**: `city` (X-axis), metrics `aqi_points`, `pm25_trend_points`, `heat_points`, `rain_points`, `humidity_points`
- **Filter mapping**: `{{city}}` must be a **Field Filter** mapped to `city_risk_scores.city` (`string/=`).
- **SQL**:
```sql
SELECT city, aqi_points, pm25_trend_points, heat_points, rain_points, humidity_points
FROM city_risk_scores
WHERE 1=1 [[AND {{city}}]]
ORDER BY risk_score DESC, city;
```

## 5. Live temperature
- **Visualization**: Line
- **Table**: `weather_live_readings`
- **Fields**: `observed_at` (X-axis), `temperature_2m` (Y-axis), series by `city` (last 24 hours)
- **Filter mapping**: `{{city}}` must be a **Field Filter** mapped to `weather_live_readings.city` (`string/=`).
- **SQL**:
```sql
SELECT observed_at, city, temperature_2m
FROM weather_live_readings
WHERE observed_at >= NOW() - INTERVAL '24 hours'
  [[AND {{city}}]]
ORDER BY observed_at, city;
```

## 6. Risk score history
- **Visualization**: Line
- **Table**: `city_score_history`
- **Fields**: `run_date` (X-axis), `risk_score` (Y-axis), series by `city`
- **Filter mapping**: `{{city}}` must be a **Field Filter** mapped to `city_score_history.city` (`string/=`), and `{{date_range}}` must be a **Field Filter** mapped to `city_score_history.run_date` (`date/all-options`).
- **SQL**:
```sql
SELECT run_date, city, risk_score
FROM city_score_history
WHERE 1=1
  [[AND {{city}}]]
  [[AND {{date_range}}]]
ORDER BY run_date, city;
```
