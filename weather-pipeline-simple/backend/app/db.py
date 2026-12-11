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
