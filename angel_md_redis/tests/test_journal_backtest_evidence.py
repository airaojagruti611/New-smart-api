"""Fyers backtest evidence: separate file, opened read-only, labelled, never applied."""

import os
import sqlite3
import tempfile
import unittest
from unittest import mock

from app.journal_engine import backtest_evidence as BE
from app.journal_engine.database import JournalDB


class BacktestEvidenceTest(unittest.TestCase):
    def test_missing_file(self):
        ev = BE.load("/nonexistent/backtest_evidence.sqlite3")
        self.assertFalse(ev["available"])
        self.assertIn("no backtest evidence", BE.render(ev))

    def test_default_path_next_to_live_db(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("JE_BACKTEST_EVIDENCE", None)
            self.assertEqual(BE.default_path("/x/journal/trade_journal.sqlite3"), "/x/journal/backtest_evidence.sqlite3")
        with mock.patch.dict(os.environ, {"JE_BACKTEST_EVIDENCE": "/y/e.sqlite3"}):
            self.assertEqual(BE.default_path("/x/j.sqlite3"), "/y/e.sqlite3")

    def test_read_only_and_labelled(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "backtest_evidence.sqlite3")
            db = JournalDB(p)
            db.add_model_version({"version_id": "EXIT_REPLAY_BACKTEST-r1", "kind": "EXIT_REPLAY_BACKTEST",
                                  "created_ms": 1, "dataset_json": {"entries": 10}})
            for i, st in enumerate(("VALIDATED", "REJECTED")):
                db.save_recommendation({"rec_id": f"BT|{i}", "created_ms": 1, "scope": "ALL|ALL", "candidate": "B",
                                        "baseline": "ADAPTIVE_TSL", "status": st, "expected_net_benefit_pct": 1.0 - i,
                                        "holdout_n": 30, "text": "t"})
            db.close()
            before = os.path.getmtime(p)
            ev = BE.load(p, "VALIDATED")
            self.assertTrue(ev["available"])
            self.assertEqual([r["rec_id"] for r in ev["recommendations"]], ["BT|0"])
            self.assertEqual(ev["recommendations"][0]["label"], BE.LABEL)
            self.assertEqual(ev["counts"], {"VALIDATED": 1, "REJECTED": 1})
            self.assertEqual(ev["run"]["dataset_json"]["entries"], 10)
            self.assertIn("[BACKTEST_EVIDENCE] VALIDATED", BE.render(ev))
            self.assertEqual(os.path.getmtime(p), before)
            ro = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
            with self.assertRaises(sqlite3.OperationalError):
                ro.execute("DELETE FROM parameter_recommendations")
            ro.close()


if __name__ == "__main__":
    unittest.main()
