from functools import lru_cache
import os
from urllib.parse import quote_plus


class Settings:
    """Application settings sourced strictly from environment variables (never exposed to clients)."""

    def __init__(self):
        self.app_title = "India Environmental Intelligence API"
        self.app_version = "1.0.0"
        self.pg_host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
        self.pg_port = int(os.environ.get("POSTGRES_PORT", "5433"))
        self.pg_db = os.environ.get("POSTGRES_DB", "weather_pipeline_db")
        self.ro_user = os.environ.get("METABASE_ANALYTICS_USER", "metabase_ro")
        self.ro_password = os.environ.get("METABASE_ANALYTICS_PASSWORD", "")
        self.database_url = os.environ.get("BACKEND_DATABASE_URL", "").strip()
        self.airflow_health_url = os.environ.get("AIRFLOW_HEALTH_URL", "http://127.0.0.1:8081/health").strip()
        self.airflow_public_url = os.environ.get("AIRFLOW_PUBLIC_URL", "http://127.0.0.1:8081").strip()
        self.metabase_public_url = os.environ.get(
            "METABASE_PUBLIC_URL", "http://127.0.0.1:3000/dashboard/2#refresh=300"
        ).strip()
        self.cache_ttl_seconds = int(os.environ.get("BACKEND_CACHE_TTL_SECONDS", "30"))
        self.historical_lookback_days = int(os.environ.get("PIPELINE_HISTORICAL_DAYS", "90"))
        raw_origins = os.environ.get(
            "BACKEND_CORS_ORIGINS", "http://127.0.0.1:3001,http://localhost:3001"
        )
        self.cors_origins = [o.strip() for o in raw_origins.split(",") if o.strip()]

    def build_sqlalchemy_url(self):
        if self.database_url:
            return self.database_url
        user_q = quote_plus(self.ro_user)
        pass_q = quote_plus(self.ro_password)
        return f"postgresql+psycopg2://{user_q}:{pass_q}@{self.pg_host}:{self.pg_port}/{self.pg_db}"


@lru_cache(maxsize=1)
def get_settings():
    return Settings()
