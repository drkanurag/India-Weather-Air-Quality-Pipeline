from datetime import date, timedelta
import os
from pathlib import Path
import sys
import unittest

import numpy as np
import pandas as pd

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from pipeline_utils import (  # noqa: E402
    BANK_TICKERS,
    DEFAULT_SCORING_CONFIG,
    compute_symbol_indicators,
    dataframe_records,
    normalize_yfinance_frame,
    score_feature_snapshot,
)


class PipelineUtilsTests(unittest.TestCase):
    def test_bank_tickers_matches_plan(self):
        self.assertEqual(len(BANK_TICKERS), 8)
        self.assertTrue(all(ticker.endswith(".NS") for ticker in BANK_TICKERS))

    def test_normalize_yfinance_multiindex_frame(self):
        idx = pd.to_datetime(["2026-12-03", "2026-12-04"])
        cols = pd.MultiIndex.from_tuples(
            [("Close", "SBIN.NS"), ("High", "SBIN.NS"), ("Low", "SBIN.NS"), ("Open", "SBIN.NS"), ("Volume", "SBIN.NS")]
        )
        raw = pd.DataFrame([[100.0, 102.0, 99.0, 100.5, 1000], [101.0, 103.0, 100.0, 100.0, 1200]], index=idx, columns=cols)
        raw.index.name = "Date"

        normalized = normalize_yfinance_frame(raw, "SBIN.NS", time_column="date")
        self.assertIn("date", normalized.columns)
        self.assertIn("close", normalized.columns)
        self.assertTrue((normalized["symbol"] == "SBIN.NS").all())

    def test_compute_symbol_indicators_handles_flat_prices_for_rsi(self):
        start = date(2026, 1, 1)
        rows = []
        for i in range(40):
            rows.append(
                {
                    "date": start + timedelta(days=i),
                    "symbol": "TESTBANK.NS",
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.0,
                    "volume": 1000,
                }
            )
        indicators = compute_symbol_indicators(pd.DataFrame(rows))
        self.assertFalse(indicators.empty)
        self.assertTrue((indicators["rsi"] == 50.0).all())
        self.assertTrue((indicators["drawdown_pct"] == 0.0).all())
        self.assertTrue((indicators["volatility_20d"] == 0.0).all())

    def test_scoring_rules_and_missing_fundamentals(self):
        df = pd.DataFrame(
            [
                {
                    "symbol": "MAX.NS",
                    "trend_signal": 1,
                    "momentum_flag": 1,
                    "volume_flag": 1,
                    "pe_ratio": 10.0,
                    "beta": 0.4,
                    "drawdown_pct": -6.0,
                    "close": 250.0,
                },
                {
                    "symbol": "MID.NS",
                    "trend_signal": 1,
                    "momentum_flag": 0,
                    "volume_flag": 0,
                    "pe_ratio": 15.0,
                    "beta": np.nan,
                    "drawdown_pct": -2.0,
                    "close": 500.0,
                },
                {
                    "symbol": "ZERO.NS",
                    "trend_signal": 0,
                    "momentum_flag": 0,
                    "volume_flag": 0,
                    "pe_ratio": np.nan,
                    "beta": 0.8,
                    "drawdown_pct": 0.0,
                    "close": 100.0,
                },
            ]
        )
        scores = score_feature_snapshot(df, DEFAULT_SCORING_CONFIG).set_index("symbol")
        self.assertEqual(scores.loc["MAX.NS", "final_score"], 9)
        self.assertEqual(scores.loc["MID.NS", "final_score"], 3)
        self.assertEqual(scores.loc["MID.NS", "risk_score"], 0)
        self.assertEqual(scores.loc["ZERO.NS", "final_score"], 0)
        self.assertEqual(scores.loc["ZERO.NS", "valuation_score"], 0)

    def test_dataframe_records_converts_nulls_and_numpy_types(self):
        df = pd.DataFrame(
            {
                "symbol": ["SBIN.NS"],
                "market_cap": pd.Series([pd.NA], dtype="Int64"),
                "beta": [np.float64(0.35)],
                "ts": [pd.Timestamp("2026-12-05T05:00:00Z")],
            }
        )
        records = dataframe_records(df)
        self.assertEqual(len(records), 1)
        self.assertIsNone(records[0][1])
        self.assertIsInstance(records[0][2], float)
        self.assertEqual(type(records[0][3]).__name__, "datetime")


class DagStructureTests(unittest.TestCase):
    def test_airflow_dags_match_plan(self):
        os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
        from airflow.models import DagBag

        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
        self.assertEqual(dagbag.import_errors, {})

        expected_edges = {
            "banking_ingestion_dag": [
                ("fetch_daily_prices", "load_to_postgres"),
                ("fetch_fundamentals", "load_to_postgres"),
            ],
            "banking_features_dag": [
                ("compute_indicators", "join_fundamentals"),
                ("join_fundamentals", "add_trend_flags"),
                ("add_trend_flags", "load_and_export"),
            ],
            "banking_scoring_dag": [
                ("score_latest_rows", "build_latest_snapshot"),
                ("build_latest_snapshot", "build_top_picks"),
                ("build_top_picks", "load_and_export"),
            ],
            "banking_live_dag": [
                ("fetch_5min_bars", "append_to_postgres"),
                ("append_to_postgres", "export_live_csv"),
            ],
            "banking_master_pipeline_dag": [
                ("trigger_ingestion", "trigger_features"),
                ("trigger_features", "trigger_scoring"),
            ],
        }
        self.assertEqual(set(dagbag.dags.keys()), set(expected_edges.keys()))

        for dag_id, edges in expected_edges.items():
            dag = dagbag.dags[dag_id]
            for upstream, downstream in edges:
                self.assertIn(downstream, dag.get_task(upstream).downstream_task_ids)

        master_dag = dagbag.dags["banking_master_pipeline_dag"]
        for task in master_dag.tasks:
            self.assertIsNotNone(task.execution_timeout)


if __name__ == "__main__":
    unittest.main()
