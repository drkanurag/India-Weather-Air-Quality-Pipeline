from functools import lru_cache
import os
from pathlib import Path
import re
from urllib.parse import quote_plus, urlparse

_DSN_CRED_RE = re.compile(r"(postgresql(?:\+\w+)?://[^:/\s]+:)([^@/\s]+)(@)")


def _env_first(*keys: str, default: str = "") -> tuple[str, str]:
    for key in keys:
        val = os.environ.get(key)
        if val is not None and val.strip() != "":
            return val.strip(), key
    return default, keys[0]


def validate_http_url(url: str, label: str = "URL") -> str:
    cleaned = str(url or "").strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"Invalid {label}: expected an http:// or https:// URL")
    return cleaned


class Settings:
    """Application settings sourced strictly from environment variables (never exposed to clients)."""

    def __init__(self):
        self.app_title = "India Environmental Intelligence API"
        self.app_version = "1.0.0"
        self.pg_host = os.environ.get("POSTGRES_HOST", "127.0.0.1").strip()
        self.pg_port = int(os.environ.get("POSTGRES_PORT", "5433"))
        self.pg_db = os.environ.get("POSTGRES_DB", "weather_pipeline_db").strip()

        ro_user, self.ro_user_source = _env_first(
            "METABASE_ANALYTICS_USER", "POSTGRES_READONLY_USER", default="metabase_ro"
        )
        ro_password, self.ro_password_source = _env_first(
            "METABASE_ANALYTICS_PASSWORD", "POSTGRES_READONLY_PASSWORD", default=""
        )
        self.ro_user = ro_user
        self.ro_password = ro_password

        self.database_url = os.environ.get("BACKEND_DATABASE_URL", "").strip()
        self.airflow_health_url = os.environ.get("AIRFLOW_HEALTH_URL", "http://127.0.0.1:8081/health").strip()
        self.airflow_public_url = os.environ.get("AIRFLOW_PUBLIC_URL", "http://127.0.0.1:8081").strip()

        raw_internal_mb = os.environ.get("METABASE_INTERNAL_URL", "http://metabase:3000").strip()
        raw_public_mb = os.environ.get("METABASE_PUBLIC_URL", "http://127.0.0.1:3000").strip()
        self.metabase_internal_url = validate_http_url(raw_internal_mb, "METABASE_INTERNAL_URL")
        self.metabase_public_url = validate_http_url(raw_public_mb, "METABASE_PUBLIC_URL")
        self.metabase_dashboard_name = (
            os.environ.get("METABASE_DASHBOARD_NAME", "India Environmental Intelligence Dashboard").strip()
            or "India Environmental Intelligence Dashboard"
        )
        refresh_sec = int(os.environ.get("METABASE_REFRESH_SECONDS", "300"))
        if refresh_sec <= 0:
            raise ValueError("METABASE_REFRESH_SECONDS must be positive")
        self.metabase_refresh_seconds = refresh_sec

        self.metabase_email = os.environ.get("METABASE_EMAIL", "").strip()
        self.metabase_password = os.environ.get("METABASE_PASSWORD", "").strip()
        default_meta_path = Path(__file__).resolve().parents[2] / "runtime" / "metabase" / "dashboard_metadata.json"
        self.metabase_metadata_file = os.environ.get(
            "METABASE_METADATA_FILE", str(default_meta_path)
        ).strip()

        self.cache_ttl_seconds = int(os.environ.get("BACKEND_CACHE_TTL_SECONDS", "30"))
        self.historical_lookback_days = int(os.environ.get("PIPELINE_HISTORICAL_DAYS", "90"))

        raw_origins, _ = _env_first(
            "BACKEND_CORS_ORIGINS",
            "CORS_ORIGINS",
            default="http://127.0.0.1:3001,http://localhost:3001",
        )
        self.cors_origins = [o.strip() for o in raw_origins.split(",") if o.strip()]

    def build_sqlalchemy_url(self):
        if self.database_url:
            return self.database_url
        user_q = quote_plus(self.ro_user)
        pass_q = quote_plus(self.ro_password)
        return f"postgresql+psycopg2://{user_q}:{pass_q}@{self.pg_host}:{self.pg_port}/{self.pg_db}"

    def redact_secret(self, raw_text: str) -> str:
        masked = _DSN_CRED_RE.sub(r"\1***\3", str(raw_text or ""))
        for secret in (self.ro_password, self.metabase_password):
            if secret:
                masked = masked.replace(secret, "***")
                quoted = quote_plus(secret)
                if quoted:
                    masked = masked.replace(quoted, "***")
        return masked

    def sanitized_summary(self) -> dict:
        return {
            "host": self.pg_host,
            "port": self.pg_port,
            "database": self.pg_db,
            "user": self.ro_user,
            "password_configured": bool(self.ro_password or self.database_url),
        }


@lru_cache(maxsize=1)
def get_settings():
    return Settings()
