from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from pipeline_utils import (
    dataframe_records,
    replace_table,
    run_sql_statements,
    save_dataframe,
    score_feature_snapshot,
    upsert_table,
    utc_today,
)


DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def score_latest_rows():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    latest = postgres.get_pandas_df(
        """
        SELECT DISTINCT ON (symbol) *
        FROM banking_features_final
        ORDER BY symbol, date DESC
        """
    )
    scores = score_feature_snapshot(latest)

    today = utc_today()
    replace_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS banking_stock_scores (
            symbol TEXT PRIMARY KEY,
            final_score INTEGER NOT NULL CHECK (final_score BETWEEN 0 AND 9),
            trend_score INTEGER NOT NULL,
            momentum_score INTEGER NOT NULL,
            volume_score INTEGER NOT NULL,
            valuation_score INTEGER NOT NULL,
            risk_score INTEGER NOT NULL,
            pullback_score INTEGER NOT NULL,
            pe_ratio DOUBLE PRECISION,
            beta DOUBLE PRECISION,
            close DOUBLE PRECISION
        );
        TRUNCATE TABLE banking_stock_scores;
        """,
        """
        INSERT INTO banking_stock_scores
            (symbol, final_score, trend_score, momentum_score, volume_score,
             valuation_score, risk_score, pullback_score, pe_ratio, beta, close)
        VALUES %s
        """,
        dataframe_records(scores),
    )

    history = scores.copy()
    history.insert(0, "run_date", today)
    upsert_table(
        postgres,
        """
        CREATE TABLE IF NOT EXISTS banking_score_history (
            run_date DATE NOT NULL,
            symbol TEXT NOT NULL,
            final_score INTEGER NOT NULL CHECK (final_score BETWEEN 0 AND 9),
            trend_score INTEGER NOT NULL,
            momentum_score INTEGER NOT NULL,
            volume_score INTEGER NOT NULL,
            valuation_score INTEGER NOT NULL,
            risk_score INTEGER NOT NULL,
            pullback_score INTEGER NOT NULL,
            pe_ratio DOUBLE PRECISION,
            beta DOUBLE PRECISION,
            close DOUBLE PRECISION,
            PRIMARY KEY (run_date, symbol)
        );
        """,
        """
        INSERT INTO banking_score_history
            (run_date, symbol, final_score, trend_score, momentum_score,
             volume_score, valuation_score, risk_score, pullback_score,
             pe_ratio, beta, close)
        VALUES %s
        ON CONFLICT (run_date, symbol) DO UPDATE SET
            final_score = EXCLUDED.final_score,
            trend_score = EXCLUDED.trend_score,
            momentum_score = EXCLUDED.momentum_score,
            volume_score = EXCLUDED.volume_score,
            valuation_score = EXCLUDED.valuation_score,
            risk_score = EXCLUDED.risk_score,
            pullback_score = EXCLUDED.pullback_score,
            pe_ratio = EXCLUDED.pe_ratio,
            beta = EXCLUDED.beta,
            close = EXCLUDED.close
        """,
        dataframe_records(history),
    )
    save_dataframe(scores, f"scores/banking_scores_{today}.csv")


def build_latest_snapshot():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            """
            CREATE TABLE IF NOT EXISTS banking_dashboard_latest (
                date DATE NOT NULL,
                symbol TEXT PRIMARY KEY,
                close DOUBLE PRECISION,
                volume BIGINT,
                price_change_pct DOUBLE PRECISION,
                ma20 DOUBLE PRECISION,
                ma30 DOUBLE PRECISION,
                rsi DOUBLE PRECISION,
                macd DOUBLE PRECISION,
                volatility_20d DOUBLE PRECISION,
                drawdown_pct DOUBLE PRECISION,
                volume_spike_ratio DOUBLE PRECISION,
                pe_ratio DOUBLE PRECISION,
                market_cap BIGINT,
                beta DOUBLE PRECISION,
                eps DOUBLE PRECISION,
                trend_signal INTEGER,
                momentum_flag INTEGER,
                volume_flag INTEGER,
                final_score INTEGER NOT NULL
            )
            """,
            "TRUNCATE TABLE banking_dashboard_latest",
            """
            INSERT INTO banking_dashboard_latest
            SELECT DISTINCT ON (f.symbol) f.*, s.final_score
            FROM banking_features_final AS f
            JOIN banking_stock_scores AS s USING (symbol)
            ORDER BY f.symbol, f.date DESC
            """,
        ],
    )

    snapshot = postgres.get_pandas_df(
        "SELECT * FROM banking_dashboard_latest ORDER BY final_score DESC, symbol"
    )
    if snapshot.empty:
        raise ValueError("No rows available for the latest dashboard snapshot")


def build_top_picks():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    run_sql_statements(
        postgres,
        [
            """
            CREATE TABLE IF NOT EXISTS banking_dashboard_top_picks (
                date DATE NOT NULL,
                symbol TEXT PRIMARY KEY,
                close DOUBLE PRECISION,
                volume BIGINT,
                price_change_pct DOUBLE PRECISION,
                ma20 DOUBLE PRECISION,
                ma30 DOUBLE PRECISION,
                rsi DOUBLE PRECISION,
                macd DOUBLE PRECISION,
                volatility_20d DOUBLE PRECISION,
                drawdown_pct DOUBLE PRECISION,
                volume_spike_ratio DOUBLE PRECISION,
                pe_ratio DOUBLE PRECISION,
                market_cap BIGINT,
                beta DOUBLE PRECISION,
                eps DOUBLE PRECISION,
                trend_signal INTEGER,
                momentum_flag INTEGER,
                volume_flag INTEGER,
                final_score INTEGER NOT NULL
            )
            """,
            "TRUNCATE TABLE banking_dashboard_top_picks",
            """
            INSERT INTO banking_dashboard_top_picks
            SELECT * FROM banking_dashboard_latest
            ORDER BY final_score DESC, symbol
            LIMIT 5
            """,
        ],
    )


def load_and_export():
    postgres = PostgresHook(postgres_conn_id="stock_pipeline_postgres")
    today = utc_today()
    latest = postgres.get_pandas_df(
        "SELECT * FROM banking_dashboard_latest ORDER BY final_score DESC, symbol"
    )
    top_picks = postgres.get_pandas_df(
        "SELECT * FROM banking_dashboard_top_picks ORDER BY final_score DESC, symbol"
    )
    if latest.empty or top_picks.empty:
        raise ValueError("Dashboard tables are empty; check the scoring tasks")
    save_dataframe(latest, f"dashboard/banking_dashboard_latest_{today}.csv")
    save_dataframe(top_picks, f"dashboard/banking_dashboard_top_picks_{today}.csv")


with DAG(
    dag_id="banking_scoring_dag",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["banking", "scoring", "dashboard"],
) as dag:
    score_latest_rows_task = PythonOperator(
        task_id="score_latest_rows",
        python_callable=score_latest_rows,
    )
    build_latest_snapshot_task = PythonOperator(
        task_id="build_latest_snapshot",
        python_callable=build_latest_snapshot,
    )
    build_top_picks_task = PythonOperator(
        task_id="build_top_picks",
        python_callable=build_top_picks,
    )
    load_and_export_task = PythonOperator(
        task_id="load_and_export",
        python_callable=load_and_export,
    )

    (
        score_latest_rows_task
        >> build_latest_snapshot_task
        >> build_top_picks_task
        >> load_and_export_task
    )
