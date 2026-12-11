export interface CitySnapshot {
  date: string;
  city: string;
  latitude: number | null;
  longitude: number | null;
  temp_mean: number | null;
  temp_max: number | null;
  temp_min: number | null;
  apparent_temp_max: number | null;
  humidity_mean: number | null;
  rain_sum_mm: number | null;
  wind_max_kmh: number | null;
  pressure_mean_hpa: number | null;
  cloud_cover_mean_pct: number | null;
  wind_gusts_max_kmh: number | null;
  pm25_mean: number | null;
  pm10_mean: number | null;
  no2_mean: number | null;
  ozone_max: number | null;
  co_mean: number | null;
  so2_mean: number | null;
  dust_max: number | null;
  uv_index_max: number | null;
  aqi_max: number | null;
  aqi_category: string | null;
  pm25_7d_avg: number | null;
  pm25_prev_7d_avg: number | null;
  pm25_rising_flag: number | null;
  heat_level: number | null;
  rain_flag: number | null;
  humid_flag: number | null;
  weather_obs_count: number | null;
  aq_obs_count: number | null;
  data_completeness_pct: number | null;
  temp_dod_change: number | null;
  pm25_dod_change: number | null;
  risk_score: number | null;
  risk_category: string;
  score_status: string;
  score_confidence: string;
  contributing_factors: string | null;
  live_observed_at?: string | null;
  live_temp_c?: number | null;
  live_humidity_pct?: number | null;
  live_feels_like_c?: number | null;
  live_rain_mm?: number | null;
  live_wind_kmh?: number | null;
  live_pressure_hpa?: number | null;
  live_cloud_cover_pct?: number | null;
  live_wind_gusts_kmh?: number | null;
  live_pm25?: number | null;
  live_pm10?: number | null;
  live_us_aqi?: number | null;
  sync_status?: string | null;
  is_stale_or_mismatched?: boolean | null;
  live_age_minutes?: number | null;
  live_is_stale?: boolean;
}

export interface KpiMetric {
  run_date: string;
  kpi_name: string;
  actual_value: number | null;
  target_value: number;
  unit: string;
  source_table: string;
  formula: string;
  kpi_status: string;
}

export interface LiveReading {
  observed_at: string;
  weather_observed_at: string;
  air_quality_observed_at: string | null;
  timestamp_diff_minutes: number | null;
  is_stale_or_mismatched: boolean;
  is_stale: boolean;
  age_minutes: number | null;
  freshness_label: string;
  sync_status: string;
  invalid_values_count: number;
  city: string;
  temperature_2m: number | null;
  relative_humidity_2m: number | null;
  apparent_temperature: number | null;
  precipitation: number | null;
  wind_speed_10m: number | null;
  surface_pressure: number | null;
  cloud_cover: number | null;
  wind_gusts_10m: number | null;
  pm2_5: number | null;
  pm10: number | null;
  us_aqi: number | null;
}

export interface RiskScoreRecord {
  city: string;
  latitude: number | null;
  longitude: number | null;
  risk_score: number | null;
  risk_category: string;
  score_status: string;
  score_confidence: string;
  data_completeness_pct: number | null;
  aqi_points: number | null;
  pm25_trend_points: number | null;
  heat_points: number | null;
  rain_points: number | null;
  humidity_points: number | null;
  contributing_factors: string;
  aqi_max: number | null;
  pm25_mean: number | null;
  apparent_temp_max: number | null;
  rain_sum_mm: number | null;
  score_date: string;
  run_date: string;
}

export interface Pm25Forecast {
  forecast_date: string;
  based_on_date: string;
  city: string;
  predicted_pm25: number;
  persistence_baseline_pm25: number;
  is_forecast: boolean;
  model_name: string;
  train_rows: number;
  val_rows: number | null;
  test_rows: number;
  validation_mae: number | null;
  model_mae: number;
  model_rmse: number;
  baseline_mae: number;
  baseline_rmse: number;
  baseline_7d_mae: number | null;
  beats_baseline: boolean;
}

export interface MetabaseStatus {
  service_status: string;
  dashboard_status: string;
  dashboard_name: string | null;
  dashboard_id: number | null;
  dashboard_url: string | null;
  metabase_home_url: string;
  total_cards: number | null;
  total_filters: number | null;
  expected_cards?: number;
  expected_filters?: number;
  missing_cards?: number | null;
  missing_filters?: number | null;
  missing_filter_mappings?: string[];
  optional_analytics_available?: boolean;
  query_verified?: boolean;
  verification_timestamp?: string | null;
  refresh_seconds: number | null;
  embedding_available: boolean;
  stale_metadata_detected?: boolean;
  duplicate_dashboards_detected?: number;
  message: string;
  checked_at: string;
}
