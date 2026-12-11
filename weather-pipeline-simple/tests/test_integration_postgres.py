"""PostgreSQL 15 integration & legacy migration tests (set TEST_POSTGRES_DSN to enable)."""
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
import json
from io import StringIO
import os
from pathlib import Path
import sys
import unittest
import uuid
from unittest.mock import patch

import pandas as pd
import psycopg2
from psycopg2 import sql
from sqlalchemy import create_engine

PROJECT_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_DIR / "dags"
SCRIPTS_DIR = PROJECT_DIR / "scripts"
for path_dir in (DAGS_DIR, SCRIPTS_DIR):
    if str(path_dir) not in sys.path:
        sys.path.insert(0, str(path_dir))

import airflow_db  # noqa: E402
from airflow_db import (  # noqa: E402
    get_active_runs,
    get_dag_run,
    get_dag_run_state,
    get_master_diagnostics,
    get_run_ids_for_execution_date,
    get_task_instances,
)
from pipeline_utils import (  # noqa: E402
    CITIES,
    FEATURE_COLUMNS,
    IST,
    build_feature_alter_statements,
    build_feature_create_sql,
    dataframe_records,
    ensure_city_score_history_schema,
    ensure_readonly_analytics_role,
    finalize_api_metric,
    ist_now,
    read_sql_df,
    record_api_metrics,
    record_pipeline_execution_report,
    run_sql_statements,
    upsert_table,
)


@unittest.skipUnless(
    bool(os.environ.get("TEST_POSTGRES_DSN")),
    "Set TEST_POSTGRES_DSN to run PostgreSQL metadata-query integration tests.",
)
class AirflowMetadataQueryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn = os.environ["TEST_POSTGRES_DSN"]
        cls.schema = f"airflow_query_test_{uuid.uuid4().hex}"
        cls.failure_schema = f"airflow_query_failure_{uuid.uuid4().hex}"
        cls.admin_connection = psycopg2.connect(cls.dsn)
        with cls.admin_connection.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema)))
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.failure_schema)))
        cls.admin_connection.commit()
        cls.connection = psycopg2.connect(
            cls.dsn,
            options=f"-c search_path={cls.schema}",
        )
        with cls.connection.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE dag_run (
                    dag_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    state TEXT,
                    start_date TIMESTAMPTZ,
                    end_date TIMESTAMPTZ,
                    execution_date TIMESTAMPTZ,
                    PRIMARY KEY (dag_id, run_id)
                );
                CREATE TABLE task_instance (
                    dag_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    state TEXT,
                    try_number INTEGER,
                    start_date TIMESTAMPTZ,
                    end_date TIMESTAMPTZ,
                    map_index INTEGER NOT NULL DEFAULT -1
                );
                """
            )
            cls.parent_run_id = "ci__parent' OR TRUE --"
            cls.child_dag_id = "weather_ingestion_dag"
            cls.child_run_id = f"{cls.parent_run_id}__{cls.child_dag_id}"
            cursor.execute(
                """
                INSERT INTO dag_run
                    (dag_id, run_id, state, start_date, end_date, execution_date)
                VALUES
                    (%s, %s, 'success', '2026-01-01T00:00:00Z', '2026-01-01T00:01:00Z',
                     '2026-01-01T00:00:00Z'),
                    (%s, %s, 'success', '2026-01-01T00:01:00Z', '2026-01-01T00:02:00Z',
                     '2026-01-01T00:00:00Z'),
                    (%s, %s, 'running', '2026-01-01T00:00:00Z', NULL,
                     '2026-01-01T00:00:00Z')
                """,
                (
                    "weather_master_pipeline_dag",
                    cls.parent_run_id,
                    cls.child_dag_id,
                    cls.child_run_id,
                    "other_dag",
                    "other-run",
                ),
            )
            cursor.execute(
                """
                INSERT INTO task_instance
                    (dag_id, run_id, task_id, state, try_number, start_date, end_date)
                VALUES
                    ('weather_master_pipeline_dag', %s, 'trigger_ingestion', 'success', 1,
                     '2026-01-01T00:00:00Z', '2026-01-01T00:01:00Z'),
                    (%s, %s, 'fetch_weather', 'success', 1,
                     '2026-01-01T00:01:00Z', '2026-01-01T00:02:00Z'),
                    ('weather_master_pipeline_dag', 'unrelated-run', 'trigger_ingestion',
                     'failed', 1, '2026-01-01T00:00:00Z', NULL)
                """,
                (cls.parent_run_id, cls.child_dag_id, cls.child_run_id),
            )
        cls.connection.commit()

    @classmethod
    def tearDownClass(cls):
        cls.connection.close()
        with cls.admin_connection.cursor() as cursor:
            cursor.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema))
            )
            cursor.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.failure_schema))
            )
        cls.admin_connection.commit()
        cls.admin_connection.close()

    def tearDown(self):
        self.connection.rollback()

    def test_parameterized_queries_return_exact_parent_child_and_task_rows(self):
        parent = get_dag_run(
            self.connection,
            "weather_master_pipeline_dag",
            self.parent_run_id,
        )
        self.assertEqual(parent["run_id"], self.parent_run_id)
        self.assertEqual(parent["dag_id"], "weather_master_pipeline_dag")
        query_dsn = psycopg2.extensions.make_dsn(
            self.dsn,
            options=f"-c search_path={self.schema}",
        )
        stdout = StringIO()
        with patch.dict(os.environ, {"AIRFLOW_METADATA_DSN": query_dsn}):
            with redirect_stdout(stdout):
                result = airflow_db.main(
                    [
                        "dag-run",
                        "--dag-id",
                        "weather_master_pipeline_dag",
                        "--run-id",
                        self.parent_run_id,
                    ]
                )
        self.assertEqual(result, 0)
        self.assertEqual(json.loads(stdout.getvalue())["run_id"], self.parent_run_id)
        self.assertIsNone(
            get_dag_run(self.connection, "weather_master_pipeline_dag", "missing-run")
        )
        self.assertIsNone(
            get_dag_run(self.connection, self.child_dag_id, self.parent_run_id)
        )
        self.assertEqual(
            get_dag_run_state(self.connection, "weather_master_pipeline_dag", "missing-run"),
            None,
        )
        self.assertEqual(
            get_dag_run_state(
                self.connection,
                "weather_master_pipeline_dag",
                self.parent_run_id,
            ),
            "success",
        )

        child = get_dag_run(self.connection, self.child_dag_id, self.child_run_id)
        self.assertEqual(child["run_id"], self.child_run_id)
        self.assertEqual(
            get_run_ids_for_execution_date(
                self.connection,
                "weather_master_pipeline_dag",
                "2026-01-01T00:00:00Z",
            ),
            [self.parent_run_id],
        )
        tasks = get_task_instances(self.connection, self.child_dag_id, self.child_run_id)
        self.assertEqual([task["task_id"] for task in tasks], ["fetch_weather"])

        diagnostics = get_master_diagnostics(self.connection, self.parent_run_id)
        self.assertEqual(
            [run["run_id"] for run in diagnostics["child_runs"]],
            [self.child_run_id],
        )
        self.assertEqual(len(diagnostics["master_tasks"]), 1)
        self.assertEqual(
            [run["run_id"] for run in get_active_runs(self.connection)],
            ["other-run"],
        )

    def test_postgres_query_failure_returns_nonzero_from_cli(self):
        failure_dsn = psycopg2.extensions.make_dsn(
            self.dsn,
            options=f"-c search_path={self.failure_schema}",
        )
        stderr = StringIO()
        with patch.dict(os.environ, {"AIRFLOW_METADATA_DSN": failure_dsn}):
            with redirect_stderr(stderr):
                result = airflow_db.main(
                    [
                        "dag-run",
                        "--dag-id",
                        "weather_master_pipeline_dag",
                        "--run-id",
                        "missing",
                    ]
                )
        self.assertEqual(result, 2)
        self.assertIn("PostgreSQL query failed", stderr.getvalue())


class DirectPostgresHook:
    """Minimal PostgresHook-compatible wrapper backed by SQLAlchemy + psycopg2 for CI testing."""

    def __init__(self, dsn):
        self.dsn = dsn
        sa_dsn = dsn.replace("postgresql://", "postgresql+psycopg2://", 1) if dsn.startswith("postgresql://") else dsn
        self.engine = create_engine(sa_dsn)

    def get_sqlalchemy_engine(self):
        return self.engine

    def get_conn(self):
        return psycopg2.connect(self.dsn)

    def get_pandas_df(self, sql, parameters=None):
        return read_sql_df(self, sql, params=parameters)


@unittest.skipUnless(
    bool(os.environ.get("TEST_POSTGRES_DSN")),
    "Set TEST_POSTGRES_DSN to run PostgreSQL integration and migration tests.",
)
class PostgresIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsn = os.environ["TEST_POSTGRES_DSN"]
        cls.hook = DirectPostgresHook(cls.dsn)

    def test_legacy_and_buggy_prior_migration_repairs_rows_without_data_loss(self):
        conn = self.hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute("DROP TABLE IF EXISTS city_score_history;")
            cur.execute(
                """
                CREATE TABLE city_score_history (
                    run_date DATE NOT NULL,
                    city TEXT NOT NULL,
                    risk_score INTEGER NOT NULL CHECK (risk_score BETWEEN 0 AND 9),
                    aqi_points INTEGER NOT NULL,
                    pm25_trend_points INTEGER NOT NULL,
                    heat_points INTEGER NOT NULL,
                    rain_points INTEGER NOT NULL,
                    humidity_points INTEGER NOT NULL,
                    PRIMARY KEY (run_date, city)
                );
                INSERT INTO city_score_history VALUES
                    ('2025-01-10', 'Delhi', 8, 4, 1, 2, 1, 0),
                    ('2025-01-10', 'Mumbai', 1, 1, 0, 0, 0, 0);
                """
            )
            conn.commit()
        finally:
            cur.close()
            conn.close()

        ensure_city_score_history_schema(self.hook)

        # Simulate rows previously damaged by an older buggy migration ('Migrated historical score' + 100.0%).
        run_sql_statements(
            self.hook,
            [
                """
                UPDATE city_score_history
                SET risk_category = 'Moderate',
                    score_status = 'OK',
                    score_confidence = 'Medium',
                    data_completeness_pct = 100.0,
                    contributing_factors = 'Migrated historical score'
                WHERE observation_date = '2025-01-10';
                """
            ],
        )
        ensure_city_score_history_schema(self.hook)

        repaired = self.hook.get_pandas_df(
            "SELECT * FROM city_score_history WHERE observation_date = '2025-01-10' ORDER BY city"
        ).set_index("city")
        self.assertEqual(len(repaired), 2)
        self.assertEqual(repaired.loc["Delhi", "risk_category"], "Severe")
        self.assertEqual(repaired.loc["Mumbai", "risk_category"], "Low")
        self.assertEqual(repaired.loc["Delhi", "score_status"], "LEGACY_MIGRATED")
        self.assertEqual(repaired.loc["Delhi", "score_confidence"], "Unknown")
        self.assertTrue(pd.isna(repaired.loc["Delhi", "data_completeness_pct"]))

    def test_stage_metrics_execution_reports_upserts_and_readonly_role(self):
        m_ok = finalize_api_metric(
            {
                "recorded_at": ist_now() - timedelta(minutes=1),
                "dag_id": "test_dag",
                "task_id": "t1",
                "dataset_name": "weather_hourly",
                "mode": "hourly",
                "endpoint": "https://api.open-meteo.com/v1/forecast",
                "http_status": 200,
                "http_success": True,
                "records_fetched": 8,
                "duplicates_detected": 2,
                "error_reason": None,
            },
            parse_success=True,
            validation_success=True,
            db_ingestion_success=True,
        )
        m_db_fail = finalize_api_metric(
            {
                "recorded_at": ist_now(),
                "dag_id": "test_dag",
                "task_id": "t2",
                "dataset_name": "weather_hourly",
                "mode": "hourly",
                "endpoint": "https://api.open-meteo.com/v1/forecast",
                "http_status": 200,
                "http_success": True,
                "records_fetched": 8,
                "duplicates_detected": 0,
                "error_reason": "Simulated DB write failure",
            },
            parse_success=True,
            validation_success=True,
            db_ingestion_success=False,
        )
        record_api_metrics(self.hook, [m_ok, m_db_fail])
        record_pipeline_execution_report(
            self.hook, "test_dag", "t2", "FAILED", records_processed=0, failure_reason="Simulated DB write failure"
        )

        # Preserve historical weather_features_final rows older than lookback window across refreshes.
        run_sql_statements(
            self.hook,
            [
                build_feature_create_sql("weather_features_final", primary_key=("date", "city")),
                *build_feature_alter_statements("weather_features_final"),
            ],
        )
        old_row = {col: None for col in FEATURE_COLUMNS}
        old_row.update({"date": date(2024, 1, 1), "city": CITIES[0]["name"], "temp_mean": 15.0, "data_completeness_pct": 100.0})
        df_old = pd.DataFrame([old_row])[list(FEATURE_COLUMNS)]
        cols = ", ".join(FEATURE_COLUMNS)
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in FEATURE_COLUMNS if c not in ("date", "city"))
        for _ in range(2):
            upsert_table(
                self.hook,
                "SELECT 1;",
                f"INSERT INTO weather_features_final ({cols}) VALUES %s ON CONFLICT (date, city) DO UPDATE SET {updates}",
                dataframe_records(df_old),
            )
        cnt = self.hook.get_pandas_df(
            "SELECT COUNT(*) AS n FROM weather_features_final WHERE date = '2024-01-01' AND city = 'Delhi'"
        )["n"].iloc[0]
        self.assertEqual(int(cnt), 1)

        if os.environ.get("METABASE_ANALYTICS_PASSWORD"):
            self.assertTrue(ensure_readonly_analytics_role(self.hook))
            ro_dsn = os.environ.get("TEST_RO_POSTGRES_DSN")
            if ro_dsn:
                ro_conn = psycopg2.connect(ro_dsn)
                ro_cur = ro_conn.cursor()
                try:
                    ro_cur.execute("SELECT COUNT(*) FROM weather_features_final;")
                    self.assertEqual(ro_cur.fetchone()[0], 1)
                    with self.assertRaises(psycopg2.errors.InsufficientPrivilege):
                        ro_cur.execute("DELETE FROM weather_features_final;")
                    ro_conn.rollback()
                finally:
                    ro_cur.close()
                    ro_conn.close()


if __name__ == "__main__":
    unittest.main()
