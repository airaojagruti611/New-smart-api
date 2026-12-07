"""Real journal trades feed Adaptive Learning (md:journal:outcome) with SIE's bucket keys."""

from __future__ import annotations

import unittest

from app.strike_learning import compute_all_stats
from app.trade_journal import apply_charges, close_position, learning_outcome_row, open_position

BKEY = "BULLISH|EM_0.5-1|ATM|D_0.50-0.65"
EKEY = BKEY + "|IV_15-25|OI_100K-1M|SP_LT0.5|VO_0.1-0.5"


def _icare(**over):
    d = {"symbol": "NIFTY", "tradingsymbol": "NIFTY24500CE", "side": "CE", "strike": "24500",
         "recommended_lots": "1", "lot_size": "75", "premium": "100", "stop_loss_premium": "80",
         "target_premium": "130", "hold_minutes": "60", "spot": "24500",
         "regime": "BULLISH", "bucket_key": BKEY, "bucket_key_ext": EKEY, "delta": "0.55"}
    d.update(over)
    return d


def _closed(exit_px: float, **over) -> dict:
    pos = open_position(_icare(**over), 100.0, 1_000)
    return apply_charges(close_position(pos, exit_px, 61_000, "TARGET"), 0.0, 0.0)


class LearningOutcomeRowTest(unittest.TestCase):
    def test_bucket_keys_survive_open_to_close(self):
        rec = _closed(120.0)
        self.assertEqual(rec["bucket_key"], BKEY)
        self.assertEqual(rec["bucket_key_ext"], EKEY)

    def test_row_fields(self):
        row = learning_outcome_row(_closed(120.0))
        self.assertEqual(row["source"], "journal")
        self.assertEqual(row["excluded_from_stats"], "false")
        self.assertAlmostEqual(float(row["pnl_pct"]), 20.0)
        self.assertEqual(row["bucket_key"], BKEY)
        self.assertEqual(row["mfe_pct"], "0.000")   # premium never marked above entry here
        self.assertTrue(all(isinstance(v, str) for v in row.values()))

    def test_net_of_charges(self):
        pos = open_position(_icare(), 100.0, 1_000)
        rec = apply_charges(close_position(pos, 101.0, 61_000, "TIME"), 50.0, 50.0)   # +75 gross, -25 net
        row = learning_outcome_row(rec)
        self.assertLess(float(row["pnl_pct"]), 0)
        self.assertEqual(row["win"], "0")

    def test_missing_bucket_is_excluded(self):
        row = learning_outcome_row(_closed(120.0, bucket_key="", bucket_key_ext=""))
        self.assertEqual(row["excluded_from_stats"], "true")

    def test_strike_learning_counts_journal_rows(self):
        rows = [learning_outcome_row(_closed(120.0)) for _ in range(3)]
        rows += [learning_outcome_row(_closed(90.0))]
        stats = compute_all_stats(rows)
        self.assertEqual(stats[BKEY].n, 4)
        self.assertEqual(stats[EKEY].n, 4)
        self.assertEqual(stats[BKEY].wins, 3)


class SimpleBucketAndSourcesTest(unittest.TestCase):
    def test_row_has_simple_key(self):
        row = learning_outcome_row(_closed(120.0))
        self.assertEqual(row["bucket_key_simple"], "SIMPLE|CE|ATM|D_0.50-0.65")

    def test_simple_bucket_counted(self):
        stats = compute_all_stats([learning_outcome_row(_closed(120.0)) for _ in range(2)])
        self.assertEqual(stats["SIMPLE|CE|ATM|D_0.50-0.65"].n, 2)

    def test_only_journal_rows_by_default(self):
        from app.strike_learning import filter_sources
        rows = [learning_outcome_row(_closed(120.0)), {"bucket_key": BKEY, "pnl_pct": "-50"}]
        self.assertEqual(len(filter_sources(rows, ["journal"])), 1)
        self.assertEqual(len(filter_sources(rows, ["*"])), 2)
        self.assertEqual(len(filter_sources(rows, [])), 2)

    def test_simple_key_from_bucket(self):
        from app.learning_keys import simple_key_from_bucket
        self.assertEqual(simple_key_from_bucket("", "CE"), "")
        self.assertEqual(simple_key_from_bucket(BKEY, ""), "")
        self.assertEqual(simple_key_from_bucket(BKEY, "pe"), "SIMPLE|PE|ATM|D_0.50-0.65")


if __name__ == "__main__":
    unittest.main()
