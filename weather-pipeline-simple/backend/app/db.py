from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import math

from sqlalchemy import create_engine, text

from .config import get_settings

IST = timezone(timedelta(hours=5, minutes=30))

_ENGINE = None


def get_engine():
    global _ENGINE
    if _ENGINE is None:
        settings = get_settings()
        _ENGINE = create_engine(
            settings.build_sqlalchemy_url(),
            pool_pre_ping=True,
            pool_size=5,
            max_overflow=10,
            connect_args={"connect_timeout": 5},
        )
    return _ENGINE


def _serialize_value(val):
    if val is None:
        return None
    if isinstance(val, Decimal):
        fval = float(val)
        return None if not math.isfinite(fval) else fval
    if isinstance(val, float):
        return None if not math.isfinite(val) else val
    if isinstance(val, datetime):
        dt = val.astimezone(IST) if val.tzinfo is not None else val.replace(tzinfo=timezone.utc).astimezone(IST)
        return dt.isoformat()
    if isinstance(val, date):
        return val.isoformat()
    return val


def serialize_row(mapping):
    return {k: _serialize_value(v) for k, v in mapping.items()}


def query_all(sql, params=None):
    engine = get_engine()
    with engine.connect() as conn:
        result = conn.execute(text(sql), params or {})
        return [serialize_row(row) for row in result.mappings().all()]


def query_one(sql, params=None):
    rows = query_all(sql, params=params)
    return rows[0] if rows else None


def table_exists(table_name):
    row = query_one(
        """
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public' AND table_name = :table_name
        ) AS exists_flag
        """,
        {"table_name": table_name},
    )
    return bool(row and row.get("exists_flag"))


def get_existing_tables(table_names):
    names = sorted({str(t) for t in table_names if t})
    if not names:
        return set()
    placeholders = ", ".join(f":t{i}" for i in range(len(names)))
    params = {f"t{i}": name for i, name in enumerate(names)}
    rows = query_all(
        f"""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name IN ({placeholders})
        """,
        params,
    )
    return {r["table_name"] for r in rows}


def diagnose_database_error(exc: Exception, settings=None) -> dict:
    """Return sanitised, structured DB error classification without leaking credentials."""
    settings = settings or get_settings()
    raw = str(exc)
    lowered = raw.lower()
    redacted = settings.redact_secret(raw)

    if not settings.ro_password and not settings.database_url:
        return {
            "error_code": "MISSING_READONLY_PASSWORD",
            "detail": (
                f"Read-only Postgres password is empty for user '{settings.ro_user}'. "
                "Ensure METABASE_ANALYTICS_PASSWORD is set in .env and passed to the backend container."
            ),
        }
    if "password authentication failed" in lowered or "fe_sendauth" in lowered or "no password supplied" in lowered:
        return {
            "error_code": "AUTH_FAILED",
            "detail": f"PostgreSQL authentication failed for read-only role '{settings.ro_user}'. Check METABASE_ANALYTICS_PASSWORD.",
        }
    if "does not exist" in lowered and "database" in lowered:
        return {
            "error_code": "DATABASE_NOT_FOUND",
            "detail": f"PostgreSQL database '{settings.pg_db}' does not exist on {settings.pg_host}:{settings.pg_port}.",
        }
    if "permission denied" in lowered:
        return {
            "error_code": "PERMISSION_DENIED",
            "detail": f"Read-only role '{settings.ro_user}' lacks required SELECT privileges in '{settings.pg_db}'.",
        }
    if any(tok in lowered for tok in ("could not translate host name", "connection refused", "timeout", "name or service not known", "could not connect")):
        return {
            "error_code": "DB_UNREACHABLE",
            "detail": f"Cannot reach PostgreSQL at {settings.pg_host}:{settings.pg_port} ({redacted}).",
        }
    return {
        "error_code": "DB_CONNECTIVITY_ERROR",
        "detail": f"Database connectivity check failed: {redacted}",
    }
