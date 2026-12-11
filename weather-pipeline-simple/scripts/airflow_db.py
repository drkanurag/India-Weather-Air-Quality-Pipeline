"""Read exact Airflow metadata records using bound PostgreSQL parameters."""
from __future__ import annotations

import argparse
from datetime import date, datetime, time
import json
import os
from pathlib import Path
import sys
from typing import Any
from urllib.parse import quote

import psycopg2
from psycopg2.extras import RealDictCursor


PROJECT_DIR = Path(__file__).resolve().parents[1]


def _load_dotenv() -> None:
    env_path = PROJECT_DIR / ".env"
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def metadata_dsn() -> str:
    configured_dsn = os.environ.get("AIRFLOW_METADATA_DSN")
    if configured_dsn:
        return configured_dsn

    _load_dotenv()
    user = os.environ.get("POSTGRES_USER")
    password = os.environ.get("POSTGRES_PASSWORD")
    if not user or not password:
        raise ValueError("AIRFLOW_METADATA_DSN or POSTGRES_USER and POSTGRES_PASSWORD are required")
    return (
        f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}"
        "@127.0.0.1:5433/airflow"
    )


def get_dag_run(connection, dag_id: str, run_id: str) -> dict[str, Any] | None:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(
            """
            SELECT dag_id, run_id, state, start_date, end_date
            FROM dag_run
            WHERE dag_id = %s AND run_id = %s
            """,
            (dag_id, run_id),
        )
        row = cursor.fetchone()
    return dict(row) if row is not None else None


def get_task_instances(connection, dag_id: str, run_id: str) -> list[dict[str, Any]]:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(
            """
            SELECT dag_id, run_id, task_id, state, try_number, start_date, end_date
            FROM task_instance
            WHERE dag_id = %s AND run_id = %s
            ORDER BY task_id, map_index
            """,
            (dag_id, run_id),
        )
        return [dict(row) for row in cursor.fetchall()]


def get_run_ids_for_execution_date(connection, dag_id: str, execution_date: str) -> list[str]:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT run_id
            FROM dag_run
            WHERE dag_id = %s AND execution_date = %s::timestamptz
            ORDER BY run_id
            """,
            (dag_id, execution_date),
        )
        return [row[0] for row in cursor.fetchall()]


def get_dag_run_state(connection, dag_id: str, run_id: str) -> str | None:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT state FROM dag_run WHERE dag_id = %s AND run_id = %s",
            (dag_id, run_id),
        )
        row = cursor.fetchone()
    return row[0] if row is not None else None


def get_active_runs(connection) -> list[dict[str, Any]]:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(
            """
            SELECT dag_id, run_id, state, start_date
            FROM dag_run
            WHERE state IN ('queued', 'running')
            ORDER BY start_date
            """
        )
        return [dict(row) for row in cursor.fetchall()]


def get_master_diagnostics(connection, run_id: str) -> dict[str, Any]:
    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(
            """
            SELECT task_id, state, try_number, start_date, end_date
            FROM task_instance
            WHERE dag_id = %s AND run_id = %s
            ORDER BY start_date NULLS LAST, task_id
            """,
            ("weather_master_pipeline_dag", run_id),
        )
        master_tasks = [dict(row) for row in cursor.fetchall()]
        child_prefix = f"{run_id}__"
        cursor.execute(
            """
            SELECT dag_id, run_id, state, start_date, end_date
            FROM dag_run
            WHERE left(run_id, length(%s)) = %s
            ORDER BY start_date NULLS LAST, dag_id
            """,
            (child_prefix, child_prefix),
        )
        child_runs = [dict(row) for row in cursor.fetchall()]
        cursor.execute(
            """
            SELECT dag_id, run_id, state, start_date, end_date
            FROM dag_run
            WHERE dag_id = %s
            ORDER BY start_date DESC NULLS LAST
            LIMIT %s
            """,
            ("weather_master_pipeline_dag", 5),
        )
        recent_runs = [dict(row) for row in cursor.fetchall()]
    return {
        "master_run_id": run_id,
        "master_tasks": master_tasks,
        "child_runs": child_runs,
        "recent_master_runs": recent_runs,
    }


def _json_default(value: Any) -> str:
    if isinstance(value, (date, datetime, time)):
        return value.isoformat()
    raise TypeError(f"Value of type {type(value).__name__} is not JSON serializable")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    for command in ("dag-run", "task-instances", "dag-run-state"):
        subparser = commands.add_parser(command)
        subparser.add_argument("--dag-id", required=True)
        subparser.add_argument("--run-id", required=True)

    runs_by_date = commands.add_parser("runs-by-execution-date")
    runs_by_date.add_argument("--dag-id", required=True)
    runs_by_date.add_argument("--execution-date", required=True)

    commands.add_parser("active-runs")

    diagnostics = commands.add_parser("master-diagnostics")
    diagnostics.add_argument("--run-id", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        connection = psycopg2.connect(metadata_dsn())
    except (OSError, psycopg2.Error, ValueError) as exc:
        print(f"Could not connect to Airflow metadata PostgreSQL: {exc}", file=sys.stderr)
        return 2

    try:
        if args.command == "dag-run":
            result = get_dag_run(connection, args.dag_id, args.run_id)
        elif args.command == "task-instances":
            result = get_task_instances(connection, args.dag_id, args.run_id)
        elif args.command == "dag-run-state":
            result = get_dag_run_state(connection, args.dag_id, args.run_id)
        elif args.command == "runs-by-execution-date":
            result = get_run_ids_for_execution_date(connection, args.dag_id, args.execution_date)
        elif args.command == "active-runs":
            result = get_active_runs(connection)
        elif args.command == "master-diagnostics":
            result = get_master_diagnostics(connection, args.run_id)
        else:
            parser.error(f"Unsupported command: {args.command}")
    except psycopg2.Error as exc:
        print(f"Airflow metadata PostgreSQL query failed ({args.command}): {exc}", file=sys.stderr)
        return 2
    finally:
        connection.close()

    print(json.dumps(result, default=_json_default, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
