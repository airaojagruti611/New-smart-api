"""backtest/: replay feeder (Option 2) and the day report (Options 1 + 2). Run: python -m pytest backtest/tests"""

from __future__ import annotations

import gzip
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "angel_md_redis"))

import daily_report as DR  # noqa: E402
import replay_market as RM  # noqa: E402
from app.scripmaster import option_specs, pick_nearest_expiry, prepare_scripmaster  # noqa: E402

DAY = "2026-09-21"
T0 = RM.ist_ms(DAY, "09:15")


def write(lake: Path, folder: str, day: str, rows: list, part: str = "part-1") -> None:
    p = lake / f"stream={folder}" / f"dt={day}"
    p.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(p / f"{part}.parquet", index=False)


class FakePipe:
    def __init__(self, r):
        self.r, self.ops = r, []

    def __getattr__(self, name):
        return lambda *a, **k: self.ops.append((name, a, k))

    def execute(self):
        for name, a, k in self.ops:
            getattr(self.r, name)(*a, **k)
        self.ops = []


class FakeRedis:
    def __init__(self):
        self.streams, self.kv, self.hashes = {}, {}, {}

    def pipeline(self, transaction=False):
        return FakePipe(self)

    def xadd(self, stream, fields, id="*"):
        s = self.streams.setdefault(stream, [])
        if s:
            assert RM.id_ms(id) > RM.id_ms(s[-1][0]) or (
                RM.id_ms(id) == RM.id_ms(s[-1][0]) and int(id.split("-")[1]) > int(s[-1][0].split("-")[1])), \
                f"non-increasing id {id} after {s[-1][0]}"
        s.append((id, dict(fields)))

    def set(self, k, v, ex=None):
        self.kv[k] = v

    def delete(self, *ks):
        for k in ks:
            self.hashes.pop(k, None)

    def hset(self, k, mapping):
        self.hashes.setdefault(k, {}).update(mapping)


# ── replay_market ─────────────────────────────────────────────────────────

def test_safe_target():
    with pytest.raises(SystemExit):
        RM.assert_safe_target("redis://localhost:6379/0", None)
    with pytest.raises(SystemExit):
        RM.assert_safe_target("redis://127.0.0.1:6390/0", "redis://localhost:6390/0")
    RM.assert_safe_target("redis://localhost:6390/0", "redis://localhost:6379/0")


def test_build_events_order_window_dedupe():
    eq = pd.DataFrame([
        {"_redis_id": f"{T0 + 2000}-0", "symbol": "TCS", "ltp": 101.0, "bid": float("nan")},
        {"_redis_id": f"{T0 + 1000}-0", "symbol": "TCS", "ltp": 100.0, "bid": 99.9},
        {"_redis_id": f"{T0 + 1000}-0", "symbol": "TCS", "ltp": 100.0, "bid": 99.9},      # archived twice
        {"_redis_id": f"{RM.ist_ms(DAY, '08:00')}-0", "symbol": "TCS", "ltp": 1.0},       # outside window
    ])
    opt = pd.DataFrame([{"_redis_id": f"{T0 + 1000}-1", "tradingsymbol": "X", "ltp": 5}])
    ev = RM.build_events({"md:ticks:eq": eq, "md:ticks:opt": opt}, RM.ist_ms(DAY, "09:00"), RM.ist_ms(DAY, "15:35"))
    assert [(e[0], e[1]) for e in ev] == [(f"{T0 + 1000}-0", "md:ticks:eq"), (f"{T0 + 1000}-1", "md:ticks:opt"),
                                          (f"{T0 + 2000}-0", "md:ticks:eq")]
    assert ev[2][2] == {"symbol": "TCS", "ltp": "101.0", "bid": ""}


def test_candle_history_and_seed(tmp_path):
    prev = ["2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18"]
    for i, d in enumerate(prev + [DAY]):
        bar = RM.ist_ms(d, "10:00")
        write(tmp_path, "md_candles_1m", d, [
            {"_redis_id": f"{bar}-0", "symbol": "TCS", "ts_ms": str(bar), "o": "1", "h": "1", "l": "1", "c": "1", "v": "1"},
            {"_redis_id": f"{bar}-1", "symbol": "INFY", "ts_ms": str(bar), "o": "2", "h": "2", "l": "2", "c": "2", "v": "1"},
        ])
    write(tmp_path, "md_candles_1d", "2026-09-01", [
        {"_redis_id": "1-0", "symbol": "TCS", "ts_ms": str(RM.ist_ms(d)), "o": "1", "h": "1", "l": "1", "c": "1", "v": "1"}
        for d in ["2026-08-28", "2026-08-31", DAY]])
    h = RM.candle_history(tmp_path, "md_candles_1m", DAY, history_days=2)
    assert sorted({RM.ist_ms(d, "10:00") for d in prev[-2:]}) == sorted(set(h["_bar"].astype(int)))  # last 2 days, not the day
    d1 = RM.candle_history(tmp_path, "md_candles_1d", DAY, history_days=2)
    assert len(d1) == 2                                     # all 1d history, the replayed day excluded
    r = FakeRedis()
    counts = RM.seed_candles(r, tmp_path, DAY, 5)
    assert counts["md:candles:1m"] == 8 and counts["md:candles:1d"] == 2
    assert "_redis_id" not in r.streams["md:candles:1m"][0][1]


def test_active_expiry():
    opt = pd.DataFrame([{"underlying": "TCS", "expiry": e} for e in ("2026-09-18", "2026-09-30", "2026-10-28")])
    assert RM.active_expiry(opt, DAY) == {"TCS": "2026-09-30"}


CURRENT = [
    {"token": "11536", "symbol": "TCS-EQ", "name": "TCS", "expiry": "", "strike": "-1", "lotsize": "1",
     "instrumenttype": "", "exch_seg": "NSE", "tick_size": "5.000000"},
    {"token": "999", "symbol": "TCS29DEC263100CE", "name": "TCS", "expiry": "29DEC2026", "strike": "310000.000000",
     "lotsize": "175", "instrumenttype": "OPTSTK", "exch_seg": "NFO", "tick_size": "5.000000", "freeze_qty": "5001"},
]
OPT = pd.DataFrame([
    {"tradingsymbol": "TCS30SEP263100CE", "underlying": "TCS", "expiry": "2026-09-30", "strike": "3100", "cp": "CE",
     "token": "123"},
    {"tradingsymbol": "TCS30SEP263100PE", "underlying": "TCS", "expiry": "2026-09-30", "strike": "3100", "cp": "PE",
     "token": "124"},
    {"tradingsymbol": "ABC30SEP26100CE", "underlying": "ABC", "expiry": "2026-09-30", "strike": "100", "cp": "CE",
     "token": "125"},
])


def test_synth_scripmaster_replaces_options(monkeypatch):
    rows, warnings = RM.synth_scripmaster(CURRENT, OPT)
    syms = {r["symbol"] for r in rows}
    assert "TCS-EQ" in syms and "TCS29DEC263100CE" not in syms and "TCS30SEP263100CE" in syms
    assert any("ABC" in w for w in warnings)
    df = prepare_scripmaster(pd.DataFrame(rows))
    spec = option_specs(df, ["TCS"])["TCS30SEP263100CE"]
    assert (spec["lot_size"], spec["tick"], str(spec["expiry"])) == (175.0, 0.05, "2026-09-30")
    assert float(df[df["symbol"] == "TCS30SEP263100CE"]["strike_f"].iloc[0]) == 310000.0   # Angel paise scale


def test_write_scripmaster_prefers_archive(tmp_path):
    arch = tmp_path / "scripmaster" / f"OpenAPIScripMaster-{DAY}.json.gz"
    arch.parent.mkdir()
    with gzip.open(arch, "wt") as f:
        json.dump([{"symbol": "ARCHIVED"}], f)
    out = tmp_path / "run" / "sm.json"
    src, warnings = RM.write_scripmaster(tmp_path, DAY, OPT, out)
    assert src.startswith("archived") and json.loads(out.read_text()) == [{"symbol": "ARCHIVED"}]
    cur = tmp_path / "cur.json"
    cur.write_text(json.dumps(CURRENT))
    src, _ = RM.write_scripmaster(tmp_path, "2026-09-22", OPT, out, current_path=cur)
    assert src == "rebuilt_from_ticks"


def test_feed_paces_by_clock_and_keeps_ids():
    events = [(f"{T0 + 1000 * i}-0", "md:ticks:eq", {"symbol": "TCS", "i": str(i)}) for i in range(3)]
    events.append((f"{T0 + 2500}-0", "md:greeks:snap", {"underlying": "TCS", "expiry": "2026-09-30",
                                                         "data_json": "[1]"}))
    clock = {"now": T0 - 500}
    seen_at = []

    def sleep(sec):
        clock["now"] += max(int(sec * 1000), 1)

    r = FakeRedis()
    orig = r.xadd
    r.xadd = lambda s, f, id="*": (seen_at.append((id, clock["now"])), orig(s, f, id=id))
    sent = RM.feed(r, events, lambda: clock["now"], sleep, plan={"TCS": "2026-09-30"}, log=lambda m: None)
    assert sent == {"md:ticks:eq": 3, "md:greeks:snap": 1}
    assert [i for i, _ in r.streams["md:ticks:eq"]] == [e[0] for e in events[:3]]
    assert all(at >= RM.id_ms(i) for i, at in seen_at)     # never sent before the clock reaches it
    assert r.kv["md:greeks:latest:TCS:2026-09-30"] == "[1]"
    assert r.hashes["md:active_expiry"] == {"TCS": "2026-09-30"}


# ── daily_report ──────────────────────────────────────────────────────────

def _data():
    journal = pd.DataFrame([
        {"trade_id": "A", "exec_trade_id": "E1", "tradingsymbol": "T1", "entry_ts_ms": 1000, "pnl": "-500",
         "gross_pnl": "-450", "charges": "50", "exit_reason": "SL"},
        {"trade_id": "B", "exec_trade_id": "E2", "tradingsymbol": "T2", "entry_ts_ms": 2000, "pnl": "800",
         "gross_pnl": "850", "charges": "50", "exit_reason": "TARGET"},
    ])
    icare = pd.DataFrame([
        {"ts_ms": "900", "status": "APPROVED", "tradingsymbol": "T1",
         "flags": json.dumps(["momentum_shadow:momentum_not_shortlisted", "DEPLOY_BUDGET_SHADOW"]), "reasons": "[]"},
        {"ts_ms": "1900", "status": "APPROVED", "tradingsymbol": "T2", "flags": "[]", "reasons": "[]"},
        {"ts_ms": "1950", "status": "REJECTED", "tradingsymbol": "T3", "flags": "[]",
         "reasons": json.dumps(["expected_value_not_positive"])},
    ])
    exec_df = pd.DataFrame([
        {"event": "VALIDATED", "trade_id": "E1", "slippage_gate": json.dumps({"decision": "REJECT"})},
        {"event": "VALIDATED", "trade_id": "E2", "slippage_gate": json.dumps({"decision": "NORMAL"})},
    ])
    return {"journal": journal, "icare": icare, "exec": exec_df}


def test_summary_and_shadow_groups():
    s = DR.build_summary(_data(), "t")
    assert s["trades"] == {"trades": 2, "wins": 1, "win_rate_pct": 50.0, "net_pnl": 300.0, "avg_pnl": 150.0,
                           "gross_pnl": 400.0, "charges": 100.0}
    g = s["shadow_gates"]
    assert g["momentum_shortlist"]["would_block"]["net_pnl"] == -500.0
    assert g["momentum_shortlist"]["allow"]["net_pnl"] == 800.0
    assert g["deploy_budget"]["would_reduce_or_block"]["trades"] == 1
    assert g["slippage_gate"]["would_block"]["net_pnl"] == -500.0
    assert g["slippage_gate"]["allow"]["net_pnl"] == 800.0
    assert s["icare"]["top_reject_reasons"] == {"expected_value_not_positive": 1}
    assert "momentum_shadow:momentum_not_shortlisted" in s["icare"]["shadow_flags"]
    md = DR.render(s)
    assert "Shadow gates" in md and "momentum_shortlist" in md


def test_empty_day_renders():
    s = DR.build_summary({"journal": pd.DataFrame(), "icare": pd.DataFrame(), "exec": pd.DataFrame()}, "t")
    assert "No closed trades" in DR.render(s)


def test_lake_days_and_report_cli(tmp_path):
    d = _data()
    for day in ("2026-12-01", "2026-12-02"):
        write(tmp_path, "md_journal", day, d["journal"].to_dict("records"))
        write(tmp_path, "md_icare", day, d["icare"].to_dict("records"))
        write(tmp_path, "md_exec", day, d["exec"].to_dict("records"))
    assert DR.expand_days(tmp_path, ["2026-11-30..2026-12-31"]) == ["2026-12-01", "2026-12-02"]
    out = tmp_path / "rep"
    assert DR.main(["--day", "2026-12-01..2026-12-02", "--data-lake", str(tmp_path), "--out", str(out)]) == 0
    s = json.loads((out / "summary.json").read_text())
    assert s["trades"]["trades"] == 4
    assert (out / "report.md").exists() and (out / "journal.csv").exists()
