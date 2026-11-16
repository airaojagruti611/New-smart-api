"""Learning buckets: IV / OI / bid-ask / volume dimensions, backward compatible with 4-part keys."""

from __future__ import annotations

from app.learning_keys import (
    ext_bucket_key,
    ext_dims,
    iv_bucket,
    oi_bucket,
    spread_bucket,
    volume_bucket,
)
from app.strike_learning import compute_all_stats, compute_stats
from app.strike_select import score_strike
from app.trade_outcome import close_trade, open_trade
from tests.test_strike_select import CFG, _cand, _ctx
from tests.test_trade_outcome import CFG as PCFG
from tests.test_trade_outcome import SEL, T0


def test_bucket_labels():
    assert iv_bucket(0.18) == "IV_15-25"
    assert iv_bucket(0.65) == "IV_GE60"
    assert iv_bucket(None) == "IV_NA" and iv_bucket(0) == "IV_NA"
    assert oi_bucket(250_000) == "OI_100K-1M"
    assert spread_bucket(0.8) == "SP_0.5-1" and spread_bucket(7) == "SP_GE5"
    # Liquidity Score doc Vol/OI bands
    assert volume_bucket(4200, 5000) == "VO_0.5-1.5"
    assert volume_bucket(100, 5000) == "VO_LT0.1"
    assert volume_bucket(9000, 5000) == "VO_GE1.5"
    assert volume_bucket(100, 0) == "VO_NA"


def test_ext_key_extends_base():
    k = ext_bucket_key("BULLISH|EM_1-2|ATM|D_0.50-0.65", "IV_15-25", "OI_LT100K", "SP_LT0.5", "VO_0.1-0.5")
    assert k.split("|")[:4] == ["BULLISH", "EM_1-2", "ATM", "D_0.50-0.65"]
    assert len(k.split("|")) == 8


def test_outcome_row_has_both_keys_and_old_rows_still_count():
    t = open_trade({**SEL, "iv": "0.2", "oi": "50000", "spread_pct": "0.4", "volume": "20000"}, T0, PCFG)
    row = close_trade(t, "timeout", T0 + 10_000)
    assert row["bucket_key"].count("|") == 3
    assert row["bucket_key_ext"] == row["bucket_key"] + "|IV_15-25|OI_LT100K|SP_LT0.5|VO_0.1-0.5"
    old = {"bucket_key": row["bucket_key"], "pnl_pct": "5", "excluded_from_stats": "false"}
    new = dict(row, pnl_pct="-5")
    stats = compute_all_stats([old, new])
    assert stats[row["bucket_key"]].n == 2          # base bucket: old + new rows
    assert stats[row["bucket_key_ext"]].n == 1      # extended bucket: new row only
    assert set(compute_stats([old, new])) == {row["bucket_key"]}   # legacy API unchanged


def test_strike_select_prefers_extended_bucket():
    c = _cand(24500, .62, .0011, -9, 150, oi=60000, volume=20000)
    base = score_strike(c, _ctx(), CFG)
    d = ext_dims(c.iv, c.oi, c.spread_pct, c.volume)
    ekey = ext_bucket_key(base.bucket, d["iv_bucket"], d["oi_bucket"], d["spread_bucket"], d["volume_bucket"])
    stats = {base.bucket: {"n": 80, "hist_score": 100.0}, ekey: {"n": 60, "hist_score": 0.0}}
    s = score_strike(c, _ctx(learning_stats=stats, use_learning=True), CFG)
    assert s.hist_score == 0.0 and "extended learning bucket" in s.reasons
    stats[ekey]["n"] = 5     # too few -> falls back to the 4-part bucket
    s2 = score_strike(c, _ctx(learning_stats=stats, use_learning=True), CFG)
    assert s2.hist_score == 100.0
