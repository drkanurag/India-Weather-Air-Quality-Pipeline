from datetime import date, datetime, timedelta, timezone
import logging
from typing import Optional
import urllib.parse

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
import httpx

from .cache import TTLCache
from .config import get_settings
from .db import IST, query_all, query_one, table_exists

LOGGER = logging.getLogger(__name__)

AIRFLOW_DAG_GRAPH = [
    {
        "dag_id": "weather_master_pipeline_dag",
        "role": "Daily Batch Orchestrator",
        "schedule": "30 0 * * * (06:00 IST)",
        "mode": "Batch Orchestrator",
        "upstream": [],
        "downstream": ["weather_ingestion_dag", "weather_data_quality_dag", "weather_features_dag", "weather_scoring_dag"],
        "tasks": ["trigger_ingestion", "trigger_data_quality", "trigger_features", "trigger_scoring"],
        "outputs": [],
    },
    {
        "dag_id": "weather_ingestion_dag",
        "role": "Multi-City Weather & Air Quality Ingestion",
        "schedule": "Triggered by Master (None)",
        "mode": "Batch (90d default)",
        "upstream": ["weather_master_pipeline_dag"],
        "downstream": ["weather_data_quality_dag"],
        "tasks": ["fetch_weather_hourly", "fetch_air_quality_hourly", "load_to_postgres"],
        "outputs": ["weather_raw_hourly", "air_quality_raw_hourly", "pipeline_api_metrics", "raw/*.csv"],
    },
    {
        "dag_id": "weather_data_quality_dag",
        "role": "Automated Data Quality Validation Gate",
        "schedule": "Triggered by Master (None)",
        "mode": "Quality Gate",
        "upstream": ["weather_ingestion_dag"],
        "downstream": ["weather_features_dag"],
        "tasks": ["validate_weather_quality", "validate_air_quality", "evaluate_api_and_build_report", "gate_downstream_pipeline"],
        "outputs": ["data_quality_reports", "quality/data_quality_report_<date>.csv"],
    },
    {
        "dag_id": "weather_features_dag",
        "role": "Calendar-Aware Daily Feature Engineering",
        "schedule": "Triggered by Master (None)",
        "mode": "Batch Transformation",
        "upstream": ["weather_data_quality_dag"],
        "downstream": ["weather_scoring_dag"],
        "tasks": ["compute_daily_weather", "compute_daily_air_quality", "join_and_add_flags", "load_and_export"],
        "outputs": ["weather_features_final", "features/weather_features_<date>.csv"],
    },
    {
        "dag_id": "weather_scoring_dag",
        "role": "0-9 Risk Scoring, History & KPIs",
        "schedule": "Triggered by Master (None)",
        "mode": "Scoring & KPI Engine",
        "upstream": ["weather_features_dag"],
        "downstream": [],
        "tasks": ["score_latest_rows", "build_latest_snapshot", "build_top_risk_cities", "append_score_history", "compute_pipeline_kpis", "load_and_export"],
        "outputs": ["city_risk_scores", "city_score_history", "weather_dashboard_latest", "weather_dashboard_top_risk_cities", "pipeline_kpi_metrics", "scores/*.csv", "dashboard/*.csv", "kpis/*.csv"],
    },
    {
        "dag_id": "weather_live_dag",
        "role": "Intraday Micro-Batch Polling & Sync",
        "schedule": "*/15 * * * * (24x7 every 15m)",
        "mode": "Micro-Batch Polling",
        "upstream": [],
        "downstream": [],
        "tasks": ["fetch_live_readings", "append_to_postgres", "export_live_csv"],
        "outputs": ["weather_live_readings (30d retention)", "live/weather_live_<date>.csv"],
    },
    {
        "dag_id": "weather_forecast_analytics_dag",
        "role": "7d Weather Forecast, ML PM2.5 & MAD Anomalies",
        "schedule": "0 1 * * * (06:30 IST)",
        "mode": "Optional Analytics",
        "upstream": ["weather_features_dag"],
        "downstream": [],
        "tasks": ["fetch_7d_weather_forecast", "run_pm25_forecast_and_anomalies", "export_analytics_csv"],
        "outputs": ["weather_7d_forecast", "city_pm25_forecasts", "city_environmental_anomalies", "analytics/*.csv"],
    },
]

CSV_OUTPUT_CATALOG = [
    {"id": 1, "path_pattern": "raw/weather_raw_<date>.csv", "source_table": "weather_raw_hourly", "dag_id": "weather_ingestion_dag"},
    {"id": 2, "path_pattern": "raw/airquality_raw_<date>.csv", "source_table": "air_quality_raw_hourly", "dag_id": "weather_ingestion_dag"},
    {"id": 3, "path_pattern": "quality/data_quality_report_<date>.csv", "source_table": "data_quality_reports", "dag_id": "weather_data_quality_dag"},
    {"id": 4, "path_pattern": "features/weather_features_<date>.csv", "source_table": "weather_features_final", "dag_id": "weather_features_dag"},
    {"id": 5, "path_pattern": "scores/city_scores_<date>.csv", "source_table": "city_risk_scores", "dag_id": "weather_scoring_dag"},
    {"id": 6, "path_pattern": "scores/city_score_history_<date>.csv", "source_table": "city_score_history", "dag_id": "weather_scoring_dag"},
    {"id": 7, "path_pattern": "dashboard/weather_dashboard_latest_<date>.csv", "source_table": "weather_dashboard_latest", "dag_id": "weather_scoring_dag"},
    {"id": 8, "path_pattern": "dashboard/weather_dashboard_top_risk_<date>.csv", "source_table": "weather_dashboard_top_risk_cities", "dag_id": "weather_scoring_dag"},
    {"id": 9, "path_pattern": "kpis/pipeline_kpis_<date>.csv", "source_table": "pipeline_kpi_metrics", "dag_id": "weather_scoring_dag"},
    {"id": 10, "path_pattern": "live/weather_live_<date>.csv", "source_table": "weather_live_readings", "dag_id": "weather_live_dag"},
    {"id": 11, "path_pattern": "analytics/weather_7d_forecast_<date>.csv", "source_table": "weather_7d_forecast", "dag_id": "weather_forecast_analytics_dag"},
    {"id": 12, "path_pattern": "analytics/pm25_forecasts_<date>.csv", "source_table": "city_pm25_forecasts", "dag_id": "weather_forecast_analytics_dag"},
    {"id": 13, "path_pattern": "analytics/environmental_anomalies_<date>.csv", "source_table": "city_environmental_anomalies", "dag_id": "weather_forecast_analytics_dag"},
]


def create_app() -> FastAPI:
    settings = get_settings()
    cache = TTLCache(ttl_seconds=settings.cache_ttl_seconds)

    app = FastAPI(
        title=settings.app_title,
        version=settings.app_version,
        description="Read-only PostgreSQL analytics API backing the India Weather & Air Quality Intelligence Platform.",
    )
    app.add_middleware(GZipMiddleware, minimum_size=1024)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=False,
        allow_methods=["GET"],
        allow_headers=["*"],
    )

    def cached(key: str, loader):
        hit = cache.get(key)
        if hit is not None:
            return hit
        data = loader()
        cache.set(key, data)
        return data

    def _annotate_live_freshness(rows):
        now_ist = datetime.now(IST)
        enriched = []
        for row in rows:
            item = dict(row)
            obs_str = item.get("observed_at")
            age_min = None
            if obs_str:
                try:
                    obs_dt = datetime.fromisoformat(obs_str)
                    age_min = round((now_ist - obs_dt).total_seconds() / 60.0, 1)
                except Exception:
                    age_min = None
            item["age_minutes"] = age_min
            is_dynamically_stale = age_min is None or age_min > 90.0
            item["is_stale"] = bool(item.get("is_stale_or_mismatched")) or is_dynamically_stale
            item["freshness_label"] = (
                "STALE"
                if is_dynamically_stale
                else ("SYNC_LAG" if item.get("is_stale_or_mismatched") else "FRESH")
            )
            enriched.append(item)
        return enriched

    def _valid_cities():
        rows = query_all("SELECT DISTINCT city FROM city_risk_scores ORDER BY city")
        if not rows:
            rows = query_all("SELECT DISTINCT city FROM weather_dashboard_latest ORDER BY city")
        return {r["city"] for r in rows}

    def _probe_airflow_health():
        host = (urllib.parse.urlparse(settings.airflow_health_url).hostname or "").lower()
        try:
            with httpx.Client(timeout=3.0, trust_env=host not in ("127.0.0.1", "localhost", "airflow-webserver")) as client:
                resp = client.get(settings.airflow_health_url)
                if resp.status_code == 200:
                    payload = resp.json()
                    return {
                        "reachable": True,
                        "metadatabase": payload.get("metadatabase", {}).get("status"),
                        "scheduler": payload.get("scheduler", {}).get("status"),
                    }
        except Exception as exc:
            LOGGER.debug("Airflow health probe unreachable: %s", exc)
        return {"reachable": False, "metadatabase": None, "scheduler": None}

    @app.get("/api/v1/health")
    def health():
        db_ok = False
        freshness = {}
        try:
            query_one("SELECT 1 AS ok")
            db_ok = True
            freshness_row = query_one(
                """
                SELECT
                    (SELECT MAX(date) FROM weather_features_final) AS batch_latest_date,
                    (SELECT MAX(observed_at) FROM weather_live_readings) AS live_latest_observed_at,
                    (SELECT MAX(report_date) FROM data_quality_reports) AS dq_latest_date,
                    (SELECT COUNT(DISTINCT city) FROM weather_dashboard_latest) AS cities_count
                """
            )
            freshness = freshness_row or {}
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Database health check failed: {exc}") from exc

        return {
            "status": "ok" if db_ok else "degraded",
            "database_connected": db_ok,
            "database_role": "read_only_analytics",
            "lookback_days": settings.historical_lookback_days,
            "airflow_health": _probe_airflow_health(),
            "links": {
                "airflow_url": settings.airflow_public_url,
                "metabase_url": settings.metabase_public_url,
            },
            "freshness": freshness,
            "checked_at_ist": datetime.now(IST).isoformat(),
        }

    @app.get("/api/v1/overview")
    def overview():
        def _load():
            snapshots = query_all(
                """
                SELECT w.*, l.observed_at AS live_observed_at, l.temperature_2m AS live_temp_c,
                       l.relative_humidity_2m AS live_humidity_pct, l.apparent_temperature AS live_feels_like_c,
                       l.precipitation AS live_rain_mm, l.wind_speed_10m AS live_wind_kmh,
                       l.surface_pressure AS live_pressure_hpa, l.cloud_cover AS live_cloud_cover_pct,
                       l.wind_gusts_10m AS live_wind_gusts_kmh, l.pm2_5 AS live_pm25, l.pm10 AS live_pm10,
                       l.us_aqi AS live_us_aqi, l.sync_status, l.is_stale_or_mismatched,
                       l.weather_observed_at, l.air_quality_observed_at, l.timestamp_diff_minutes
                FROM weather_dashboard_latest AS w
                LEFT JOIN LATERAL (
                    SELECT *
                    FROM weather_live_readings AS lr
                    WHERE lr.city = w.city
                    ORDER BY lr.observed_at DESC
                    LIMIT 1
                ) AS l ON TRUE
                ORDER BY w.risk_score DESC NULLS LAST, w.city
                """
            )
            for row in snapshots:
                live_obs = row.get("live_observed_at")
                if live_obs:
                    age = round((datetime.now(IST) - datetime.fromisoformat(live_obs)).total_seconds() / 60.0, 1)
                else:
                    age = None
                row["live_age_minutes"] = age
                row["live_is_stale"] = age is None or age > 90.0 or bool(row.get("is_stale_or_mismatched"))

            kpis = query_all(
                """
                SELECT kpi_name, actual_value, target_value, unit, source_table, formula, kpi_status, run_date
                FROM pipeline_kpi_metrics
                WHERE run_date = (SELECT MAX(run_date) FROM pipeline_kpi_metrics)
                ORDER BY kpi_name
                """
            )
            top_risk = query_all(
                "SELECT * FROM weather_dashboard_top_risk_cities ORDER BY risk_score DESC NULLS LAST, aqi_max DESC NULLS LAST, city"
            )
            risk_dist = query_all(
                """
                SELECT risk_category, COUNT(*) AS city_count
                FROM weather_dashboard_latest
                GROUP BY risk_category
                ORDER BY city_count DESC
                """
            )
            summary_row = query_one(
                """
                SELECT
                    COUNT(DISTINCT city) AS total_cities,
                    ROUND(AVG(aqi_max)::numeric, 1) AS avg_max_daily_aqi,
                    MAX(risk_score) AS highest_risk_score,
                    ROUND(AVG(temp_mean)::numeric, 1) AS avg_temp_c,
                    MAX(date) AS latest_batch_date
                FROM weather_dashboard_latest
                """
            )
            return {
                "summary": summary_row or {},
                "kpis": kpis,
                "cities": snapshots,
                "top_risk_cities": top_risk,
                "risk_distribution": risk_dist,
                "lookback_days": settings.historical_lookback_days,
                "generated_at_ist": datetime.now(IST).isoformat(),
            }

        return cached("overview", _load)

    @app.get("/api/v1/weather/live")
    def live_weather(
        city: Optional[str] = Query(default=None),
        include_stale: bool = Query(default=True),
    ):
        params = {}
        city_filter = ""
        if city:
            if city not in _valid_cities():
                raise HTTPException(status_code=404, detail=f"Unknown city '{city}'")
            city_filter = "AND city = :city"
            params["city"] = city

        stale_clause = "" if include_stale else "AND NOT is_stale_or_mismatched"
        latest_per_city = query_all(
            f"""
            SELECT DISTINCT ON (city) *
            FROM weather_live_readings
            WHERE 1=1 {city_filter} {stale_clause}
            ORDER BY city, observed_at DESC
            """,
            params,
        )
        series_24h = query_all(
            f"""
            SELECT observed_at, city, temperature_2m, relative_humidity_2m, apparent_temperature,
                   precipitation, wind_speed_10m, surface_pressure, cloud_cover, wind_gusts_10m,
                   pm2_5, pm10, us_aqi, sync_status, is_stale_or_mismatched
            FROM weather_live_readings
            WHERE observed_at >= COALESCE(
                (SELECT MAX(observed_at) FROM weather_live_readings),
                NOW()
            ) - INTERVAL '24 hours'
              {city_filter}
              {stale_clause}
            ORDER BY observed_at ASC, city ASC
            """,
            params,
        )
        return {
            "latest": _annotate_live_freshness(latest_per_city),
            "series_24h": _annotate_live_freshness(series_24h),
            "polling_interval_minutes": 15,
            "mode": "micro_batch_polling",
            "include_stale": include_stale,
        }

    @app.get("/api/v1/air-quality")
    def air_quality(
        city: Optional[str] = Query(default=None),
        days: int = Query(default=30, ge=7, le=92),
    ):
        params = {"days": days}
        city_clause = ""
        if city:
            if city not in _valid_cities():
                raise HTTPException(status_code=404, detail=f"Unknown city '{city}'")
            city_clause = "AND city = :city"
            params["city"] = city

        latest = query_all(
            f"""
            SELECT city, date, aqi_max, aqi_category, pm25_mean, pm10_mean, no2_mean, ozone_max,
                   co_mean, so2_mean, dust_max, uv_index_max, pm25_7d_avg, pm25_prev_7d_avg,
                   pm25_rising_flag, pm25_dod_change, pm25_wow_change, data_completeness_pct,
                   risk_score, risk_category, score_status
            FROM weather_dashboard_latest
            WHERE 1=1 {city_clause}
            ORDER BY aqi_max DESC NULLS LAST, city
            """,
            params,
        )
        trend = query_all(
            f"""
            SELECT date, city, aqi_max, pm25_mean, pm10_mean, no2_mean, ozone_max,
                   co_mean, so2_mean, dust_max, uv_index_max, aqi_category
            FROM weather_features_final
            WHERE date >= (SELECT MAX(date) FROM weather_features_final) - (:days - 1) * INTERVAL '1 day'
              {city_clause}
            ORDER BY date ASC, city ASC
            """,
            params,
        )
        live_aq = _annotate_live_freshness(
            query_all(
                f"""
                SELECT DISTINCT ON (city) city, observed_at, weather_observed_at, air_quality_observed_at,
                       timestamp_diff_minutes, sync_status, is_stale_or_mismatched, pm2_5, pm10, us_aqi
                FROM weather_live_readings
                WHERE 1=1 {city_clause}
                ORDER BY city, observed_at DESC
                """,
                params,
            )
        )
        return {
            "latest": latest,
            "live": live_aq,
            "trend": trend,
            "days": days,
            "aqi_standard_note": {
                "used_standard": "US AQI (EPA scale 0-500+, provided natively by Open-Meteo)",
                "india_naqi_difference": (
                    "India's official CPCB National AQI (NAQI) uses 24-hour average PM2.5/PM10/SO2/NO2/NH3/Pb and 8-hour CO/O3 "
                    "across 6 categories (Good, Satisfactory, Moderate, Poor, Very Poor, Severe 0-500). US AQI differs in breakpoints and averaging windows."
                ),
            },
        }

    @app.get("/api/v1/cities")
    def list_cities():
        return cached(
            "cities_list",
            lambda: {
                "cities": query_all(
                    """
                    SELECT s.city, s.latitude, s.longitude, s.risk_score, s.risk_category,
                           s.score_status, s.score_confidence, s.data_completeness_pct, s.contributing_factors,
                           d.temp_mean, d.temp_max, d.temp_min, d.apparent_temp_max, d.humidity_mean,
                           d.rain_sum_mm, d.wind_max_kmh, d.pm25_mean, d.pm10_mean, d.aqi_max, d.aqi_category,
                           d.uv_index_max, d.cloud_cover_mean_pct, d.date AS batch_date
                    FROM city_risk_scores AS s
                    LEFT JOIN weather_dashboard_latest AS d USING (city)
                    ORDER BY s.risk_score DESC NULLS LAST, s.city
                    """
                ),
                "live": _annotate_live_freshness(
                    query_all(
                        """
                        SELECT DISTINCT ON (city) *
                        FROM weather_live_readings
                        ORDER BY city, observed_at DESC
                        """
                    )
                ),
            },
        )

    @app.get("/api/v1/cities/{city_name}")
    def city_detail(city_name: str):
        if city_name not in _valid_cities():
            raise HTTPException(status_code=404, detail=f"City '{city_name}' not found")

        snapshot = query_one(
            "SELECT * FROM weather_dashboard_latest WHERE city = :city",
            {"city": city_name},
        )
        risk = query_one(
            "SELECT * FROM city_risk_scores WHERE city = :city",
            {"city": city_name},
        )
        live = query_all(
            """
            SELECT *
            FROM weather_live_readings
            WHERE city = :city
            ORDER BY observed_at DESC
            LIMIT 24
            """,
            {"city": city_name},
        )
        history = query_all(
            """
            SELECT f.*, h.risk_score, h.risk_category, h.score_status, h.score_confidence
            FROM weather_features_final AS f
            LEFT JOIN city_score_history AS h
              ON f.date = h.observation_date AND f.city = h.city
            WHERE f.city = :city
            ORDER BY f.date DESC
            LIMIT 30
            """,
            {"city": city_name},
        )
        forecast_7d = (
            query_all(
                """
                SELECT *
                FROM weather_7d_forecast
                WHERE city = :city
                ORDER BY forecast_date ASC
                """,
                {"city": city_name},
            )
            if table_exists("weather_7d_forecast")
            else []
        )
        pm25_forecast = (
            query_one(
                """
                SELECT *
                FROM city_pm25_forecasts
                WHERE city = :city
                ORDER BY forecast_date DESC
                LIMIT 1
                """,
                {"city": city_name},
            )
            if table_exists("city_pm25_forecasts")
            else None
        )
        anomalies = (
            query_all(
                """
                SELECT *
                FROM city_environmental_anomalies
                WHERE city = :city
                ORDER BY date DESC, ABS(z_score) DESC
                LIMIT 15
                """,
                {"city": city_name},
            )
            if table_exists("city_environmental_anomalies")
            else []
        )
        return {
            "city": city_name,
            "snapshot": snapshot,
            "risk": risk,
            "live_recent": _annotate_live_freshness(live),
            "history_30d": list(reversed(history)),
            "forecast_7d": forecast_7d,
            "pm25_forecast": pm25_forecast,
            "anomalies": anomalies,
        }

    @app.get("/api/v1/compare")
    def compare_cities(
        cities: str = Query(default="Delhi,Mumbai,Kolkata,Bengaluru"),
        days: int = Query(default=30, ge=7, le=92),
    ):
        requested = [c.strip() for c in cities.split(",") if c.strip()]
        valid = _valid_cities()
        selected = [c for c in requested if c in valid]
        if not selected:
            raise HTTPException(status_code=400, detail="Provide at least one valid city in ?cities=...")
        if len(selected) > 8:
            selected = selected[:8]

        placeholders = ", ".join(f":c{i}" for i in range(len(selected)))
        params = {f"c{i}": name for i, name in enumerate(selected)}
        params["days"] = days

        snapshots = query_all(
            f"""
            SELECT city, date, temp_mean, temp_max, temp_min, apparent_temp_max, humidity_mean,
                   rain_sum_mm, wind_max_kmh, pressure_mean_hpa, cloud_cover_mean_pct,
                   pm25_mean, pm10_mean, no2_mean, ozone_max, co_mean, so2_mean, dust_max, uv_index_max,
                   aqi_max, aqi_category, risk_score, risk_category, score_status, data_completeness_pct
            FROM weather_dashboard_latest
            WHERE city IN ({placeholders})
            ORDER BY risk_score DESC NULLS LAST, city
            """,
            params,
        )
        series = query_all(
            f"""
            SELECT date, city, temp_mean, pm25_mean, pm10_mean, aqi_max, humidity_mean, rain_sum_mm, wind_max_kmh
            FROM weather_features_final
            WHERE city IN ({placeholders})
              AND date >= (SELECT MAX(date) FROM weather_features_final) - (:days - 1) * INTERVAL '1 day'
            ORDER BY date ASC, city ASC
            """,
            params,
        )
        return {
            "selected_cities": selected,
            "available_cities": sorted(valid),
            "days": days,
            "snapshots": snapshots,
            "series": series,
        }

    @app.get("/api/v1/history")
    def historical_analysis(
        city: Optional[str] = Query(default=None),
        start_date: Optional[str] = Query(default=None),
        end_date: Optional[str] = Query(default=None),
        limit: int = Query(default=240, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
    ):
        filters = ["1=1"]
        params = {"limit": limit, "offset": offset}
        if city:
            if city not in _valid_cities():
                raise HTTPException(status_code=404, detail=f"Unknown city '{city}'")
            filters.append("f.city = :city")
            params["city"] = city
        if start_date:
            try:
                date.fromisoformat(start_date)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="start_date must be YYYY-MM-DD") from exc
            filters.append("f.date >= :start_date")
            params["start_date"] = start_date
        if end_date:
            try:
                date.fromisoformat(end_date)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="end_date must be YYYY-MM-DD") from exc
            filters.append("f.date <= :end_date")
            params["end_date"] = end_date

        where_sql = " AND ".join(filters)
        total_row = query_one(
            f"SELECT COUNT(*) AS total FROM weather_features_final AS f WHERE {where_sql}",
            params,
        )
        rows = query_all(
            f"""
            SELECT f.date, f.city, f.temp_mean, f.temp_max, f.temp_min, f.apparent_temp_max,
                   f.humidity_mean, f.rain_sum_mm, f.wind_max_kmh, f.pm25_mean, f.pm10_mean,
                   f.no2_mean, f.ozone_max, f.aqi_max, f.aqi_category, f.pm25_7d_avg,
                   f.pm25_prev_7d_avg, f.data_completeness_pct, f.temp_dod_change, f.pm25_dod_change,
                   h.risk_score, h.risk_category, h.score_status
            FROM weather_features_final AS f
            LEFT JOIN city_score_history AS h
              ON f.date = h.observation_date AND f.city = h.city
            WHERE {where_sql}
            ORDER BY f.date ASC, f.city ASC
            LIMIT :limit OFFSET :offset
            """,
            params,
        )
        bounds = query_one(
            "SELECT MIN(date) AS min_date, MAX(date) AS max_date FROM weather_features_final"
        )
        return {
            "total": int(total_row["total"]) if total_row else 0,
            "limit": limit,
            "offset": offset,
            "date_bounds": bounds or {},
            "rows": rows,
        }

    @app.get("/api/v1/risk")
    def risk_analysis(
        city: Optional[str] = Query(default=None),
        risk_category: Optional[str] = Query(default=None),
        days: int = Query(default=30, ge=7, le=92),
    ):
        params = {"days": days}
        clauses = ["1=1"]
        if city:
            if city not in _valid_cities():
                raise HTTPException(status_code=404, detail=f"Unknown city '{city}'")
            clauses.append("city = :city")
            params["city"] = city
        if risk_category:
            clauses.append("risk_category = :risk_category")
            params["risk_category"] = risk_category

        where_sql = " AND ".join(clauses)
        scores = query_all(
            f"""
            SELECT *
            FROM city_risk_scores
            WHERE {where_sql}
            ORDER BY risk_score DESC NULLS LAST, aqi_max DESC NULLS LAST, city
            """,
            params,
        )
        history = query_all(
            f"""
            SELECT observation_date, city, risk_score, risk_category, score_status,
                   score_confidence, data_completeness_pct,
                   aqi_points, pm25_trend_points, heat_points, rain_points, humidity_points
            FROM city_score_history
            WHERE observation_date >= (SELECT MAX(observation_date) FROM city_score_history) - (:days - 1) * INTERVAL '1 day'
              AND {where_sql}
            ORDER BY observation_date ASC, city ASC
            """,
            params,
        )
        weekly_heatmap = query_all(
            f"""
            SELECT city, TO_CHAR(date, 'IYYY-"W"IW') AS iso_week,
                   MIN(date) AS week_start,
                   ROUND(AVG(aqi_max)::numeric, 1) AS avg_max_us_aqi,
                   ROUND(AVG(pm25_mean)::numeric, 1) AS avg_pm25
            FROM weather_features_final
            WHERE 1=1 {"AND city = :city" if city else ""}
            GROUP BY city, iso_week
            ORDER BY week_start ASC, city ASC
            """,
            params,
        )
        return {
            "latest_scores": scores,
            "history": history,
            "weekly_heatmap": weekly_heatmap,
            "rubric": {
                "max_score": 9,
                "components": [
                    {"name": "aqi_points", "max": 4, "rule": "US AQI <=50:0, 51-100:1, 101-150:2, 151-200:3, >200:4"},
                    {"name": "heat_points", "max": 2, "rule": "apparent_temp_max >=40C:2, >=35C:1, else 0"},
                    {"name": "pm25_trend_points", "max": 1, "rule": "+1 when 7d avg PM2.5 > 1.10 x prior 7d avg"},
                    {"name": "rain_points", "max": 1, "rule": "+1 when daily rain_sum_mm >= 20 mm"},
                    {"name": "humidity_points", "max": 1, "rule": "+1 when daily humidity_mean >= 80%"},
                ],
                "categories": [
                    {"label": "Low", "range": "0-2"},
                    {"label": "Moderate", "range": "3-4"},
                    {"label": "High", "range": "5-6"},
                    {"label": "Severe", "range": "7-9"},
                    {"label": "Insufficient Data", "range": "NULL (completeness <75% or missing component)"},
                ],
                "disclaimer": "Educational teaching indicator based on Open-Meteo model data and US AQI; not medical or official public health advice.",
            },
        }

    @app.get("/api/v1/forecasts")
    def forecasts_and_ml(city: Optional[str] = Query(default=None)):
        params = {}
        city_clause = ""
        if city:
            if city not in _valid_cities():
                raise HTTPException(status_code=404, detail=f"Unknown city '{city}'")
            city_clause = "AND city = :city"
            params["city"] = city

        has_7d = table_exists("weather_7d_forecast")
        has_ml = table_exists("city_pm25_forecasts")
        has_anom = table_exists("city_environmental_anomalies")

        forecast_7d = (
            query_all(
                f"""
                SELECT *
                FROM weather_7d_forecast
                WHERE 1=1 {city_clause}
                ORDER BY city ASC, forecast_date ASC
                """,
                params,
            )
            if has_7d
            else []
        )
        pm25_ml = (
            query_all(
                f"""
                SELECT *
                FROM city_pm25_forecasts
                WHERE forecast_date = (SELECT MAX(forecast_date) FROM city_pm25_forecasts)
                  {city_clause}
                ORDER BY predicted_pm25 DESC, city ASC
                """,
                params,
            )
            if has_ml
            else []
        )
        anomalies = (
            query_all(
                f"""
                SELECT *
                FROM city_environmental_anomalies
                WHERE 1=1 {city_clause}
                ORDER BY date DESC, ABS(z_score) DESC
                LIMIT 100
                """,
                params,
            )
            if has_anom
            else []
        )
        return {
            "availability": {
                "weather_7d_forecast": has_7d and len(forecast_7d) > 0,
                "city_pm25_forecasts": has_ml and len(pm25_ml) > 0,
                "city_environmental_anomalies": has_anom and len(anomalies) > 0,
            },
            "weather_7d_forecast": forecast_7d,
            "pm25_ml_forecasts": pm25_ml,
            "anomalies": anomalies,
        }

    @app.get("/api/v1/quality")
    def data_quality_and_kpis():
        kpis = query_all(
            """
            SELECT run_date, kpi_name, actual_value, target_value, unit, source_table, formula, kpi_status
            FROM pipeline_kpi_metrics
            WHERE run_date = (SELECT MAX(run_date) FROM pipeline_kpi_metrics)
            ORDER BY kpi_name
            """
        )
        dq_reports = query_all(
            """
            SELECT *
            FROM data_quality_reports
            WHERE report_date = (SELECT MAX(report_date) FROM data_quality_reports)
            ORDER BY dataset_name, city
            """
        )
        api_metrics = query_all(
            """
            SELECT recorded_at, dag_id, task_id, dataset_name, mode, http_status,
                   http_success, parse_success, validation_success, db_ingestion_success,
                   processing_status, success, duration_ms, records_fetched,
                   duplicates_detected, error_reason
            FROM pipeline_api_metrics
            ORDER BY recorded_at DESC
            LIMIT 40
            """
        )
        return {
            "kpis": kpis,
            "data_quality_reports": dq_reports,
            "recent_api_metrics": api_metrics,
        }

    @app.get("/api/v1/pipeline")
    def pipeline_monitoring():
        execution_reports = (
            query_all(
                """
                SELECT executed_at, dag_id, task_id, execution_status, records_processed, details, failure_reason
                FROM pipeline_execution_reports
                ORDER BY executed_at DESC
                LIMIT 50
                """
            )
            if table_exists("pipeline_execution_reports")
            else []
        )
        latest_by_dag = {}
        for rec in execution_reports:
            dag_id = rec["dag_id"]
            if dag_id not in latest_by_dag:
                latest_by_dag[dag_id] = rec

        api_telemetry = (
            query_all(
                """
                SELECT recorded_at, dag_id, task_id, dataset_name, mode, http_status,
                       http_success, parse_success, validation_success, db_ingestion_success,
                       processing_status, success, duration_ms, records_fetched,
                       duplicates_detected, error_reason
                FROM pipeline_api_metrics
                ORDER BY recorded_at DESC
                LIMIT 30
                """
            )
            if table_exists("pipeline_api_metrics")
            else []
        )
        return {
            "airflow_health": _probe_airflow_health(),
            "links": {
                "airflow_url": settings.airflow_public_url,
                "metabase_url": settings.metabase_public_url,
            },
            "dags": AIRFLOW_DAG_GRAPH,
            "latest_by_dag": latest_by_dag,
            "execution_reports": execution_reports,
            "api_telemetry": api_telemetry,
            "csv_outputs": CSV_OUTPUT_CATALOG,
            "metabase_summary": {
                "dashboard_name": "India Environmental Intelligence Dashboard",
                "total_cards": 27,
                "kpi_cards": 8,
                "analytical_charts": 12,
                "dq_cards": 3,
                "geo_map_cards": 1,
                "optional_analytics_cards": 3,
                "filters": ["City", "Date range", "Environmental risk category", "AQI category"],
                "auto_refresh_minutes": 5,
            },
        }

    return app


app = create_app()
