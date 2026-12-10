# Metabase Cards — India Weather and Air Quality Daily

- **Dashboard Name**: `India Weather and Air Quality Daily`
- **Database Connection**: PostgreSQL (`host: postgres`, `port: 5432`, `database: weather_pipeline_db`)
- **Report Timezone**: `Asia/Kolkata`
- **Auto-refresh**: `5 minutes`
- **Dashboard Filters**: `City` (Text) and `Date range` (Date Range)

## 1. Highest-risk cities
- **Visualization**: Bar
- **Table**: `weather_dashboard_top_risk_cities`
- **Fields**: `city` (X-axis) vs `risk_score` (Y-axis)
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
- **SQL**:
```sql
SELECT run_date, city, risk_score
FROM city_score_history
WHERE 1=1
  [[AND {{city}}]]
  [[AND {{date_range}}]]
ORDER BY run_date, city;
```
