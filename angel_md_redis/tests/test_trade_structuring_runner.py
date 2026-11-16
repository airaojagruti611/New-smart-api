"""run_strike_select.apply_structuring: tier re-pick + spec rejects on a scored result."""

from __future__ import annotations

from app.strike_select import StrikeCandidate, StrikeSelectResult, with_best
from app.trade_structuring import StructConfig

import run_strike_select as rss

NOW = 1_700_000_000_000


def _c(strike, bucket, delta, premium=100.0, iv=0.2):
    return StrikeCandidate(strike=strike, token=str(strike), tradingsymbol=f"X{int(strike)}CE", side="CE",
                           delta=delta, iv=iv, premium=premium, strike_bucket=bucket,
                           score=80.0, confidence=80.0, lot_size=50)


def _res(top):
    return StrikeSelectResult(
        status="OK", signal="BUY CALL", side="CE", mode="otm1", spot=1001.0, atm=1000.0,
        strike=top[0].strike, step=10.0, expiry="2026-11-26", token=top[0].token,
        tradingsymbol=top[0].tradingsymbol, exchange="NFO", reason="ok",
        best=top[0], top3=tuple(top),
    )


def _em(move=0.018, conf=78, **kw):
    d = {"ts_ms": str(NOW), "expected_move_pct": str(move), "confidence": str(conf)}
    d.update(kw)
    return d


TOP = [_c(1010.0, "OTM1", 0.42), _c(990.0, "ITM1", 0.64), _c(1000.0, "ATM", 0.52)]


def test_itm_tier_repicks_best():
    res, dec, conf, move = rss.apply_structuring(_res(TOP), _em(), {}, StructConfig(), "enforce", NOW)
    assert dec.trade and dec.strike_tier == "ITM"
    assert res.status == "OK" and res.strike == 990.0 and res.mode == "itm1"
    assert res.top3[0].strike == 990.0 and len(res.top3) == 3
    assert abs(move - 1.8) < 1e-9 and conf == 78.0


def test_atm_tier():
    res, dec, _, _ = rss.apply_structuring(_res(TOP), _em(move=-0.009), {}, StructConfig(), "enforce", NOW)
    assert dec.strike_tier == "ATM" and res.strike == 1000.0 and res.mode == "atm"


def test_low_confidence_skips_in_enforce_but_not_shadow():
    em = _em(conf=80, confidence_adjusted="55")      # adjusted confidence wins
    res, dec, conf, _ = rss.apply_structuring(_res(TOP), em, {}, StructConfig(), "enforce", NOW)
    assert conf == 55.0 and not dec.trade
    assert res.status == "SKIP" and res.reason == "trade_structuring:LOW_CONFIDENCE"
    res2, dec2, _, _ = rss.apply_structuring(_res(TOP), em, {}, StructConfig(), "shadow", NOW)
    assert res2.status == "OK" and not dec2.trade


def test_stale_em_fails_closed():
    em = _em()
    em["ts_ms"] = str(NOW - 10 * 60_000)
    res, dec, _, _ = rss.apply_structuring(_res(TOP), em, {}, StructConfig(), "enforce", NOW)
    assert res.status == "SKIP"
    assert "MISSING_EXPECTED_MOVE" in dec.reject_reasons and "MISSING_CONFIDENCE" in dec.reject_reasons


def test_structure_sl_from_oi_support():
    res, dec, _, _ = rss.apply_structuring(_res(TOP), _em(), {"primary_support": "995"}, StructConfig(), "enforce", NOW)
    assert dec.sl_source == "structure" and dec.stop_loss > 75.0
    fields = rss.structuring_fields(dec, 78.0, 1.8)
    assert fields["ts_trade"] == "1" and fields["ts_strike_tier"] == "ITM"


def test_off_mode_untouched():
    r0 = _res(TOP)
    res, dec, _, _ = rss.apply_structuring(r0, _em(), {}, StructConfig(), "off", NOW)
    assert res is r0 and dec is None


def test_with_best_same_candidate_is_noop():
    r0 = _res(TOP)
    assert with_best(r0, r0.best) is r0
