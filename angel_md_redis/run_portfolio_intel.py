"""
run_portfolio_intel.py
──────────────────────
Module 21 upgrade — Portfolio Intelligence (Market Breadth & Volatility Engine +
capital-usage recommender). Pure logic: app/portfolio_intel/. READ-ONLY on every
input; it never places, sizes or blocks an order itself.

Reads
  md:ticks:eq                     plain XREAD (no consumer group, nothing acked): latest eq tick per
                                  stock + an in-memory price history for 1/5/15-min and momentum breadth
  md:candles:1m                   last PI_RV_WINDOW_BARS+1 closes per stock -> realised vol
  md:expected_move:latest:{SYM}   implied_volatility (annualised decimal)
  md:vix:latest  (PI_VIX_KEY)     optional India VIX doc {value|ltp, ts_ms}; or an eq tick whose symbol
                                  is in PI_VIX_SYMBOLS (default INDIAVIX,INDIA VIX)
  md:vol:history:{SYM} / :_VIX    own-history samples written here (and backfilled by
                                  scripts/portfolio_intel_report.py --backfill-vol-history)
  md:ranking:latest:*             candidate trades (Module 13 payloads, fresh within PI_CANDIDATE_MAX_AGE_SEC)
  md:portfolio:exposure           open-position exposure (run_portfolio_exposure.py)
  md:exec:active + md:exec:state:{id}   pending entries -> reserved capital / risk
  md:account:latest               broker funds; open_positions used for reconciliation
  md:circuit:state, md:control:kill_switch   hard blocks (never overridden)
  md:portfolio:intel:model        offline validation / calibration / drift doc (optional)
  sectors.json, symbols.txt       sector map and the configured universe (PI_UNIVERSE=fo -> fo_universe.json)

Writes
  md:portfolio:breadth:latest     breadth snapshot (coverage, A/D, breadth %, 1/5/15m, sectors, divergence)
  md:vol:regime:latest            volatility regime for risk sizing:
                                    regime LOW|NORMAL|HIGH|EXTREME|UNKNOWN, risk_multiplier (<= 1),
                                    allow_new_entries, min_score, composite_percentile, components, ts_ms
  md:vol:history:{SYM}            list of {"ts_ms","rv","iv"} (LPUSH + LTRIM PI_VOL_HISTORY_MAX)
  md:vol:history:_VIX             list of {"ts_ms","vix"}
  md:portfolio:intel:latest       recommender snapshot APPROVE|REDUCE_SIZE|WAIT|REJECT + reason codes
  md:portfolio:intel:stream       one entry per cycle: headline fields (flat, for the parquet archive and the
                                  offline as-of join) + `data` = the full JSON snapshot incl. model version
"""

from __future__ import annotations

import json
import os
import time
from collections import deque
from pathlib import Path
from typing import Deque, Dict, List, Optional, Tuple

import redis

from app.config import load_symbols
from app.logging_setup import setup_logger
from app.portfolio_intel.breadth import compute_breadth
from app.portfolio_intel.config import IntelConfig
from app.portfolio_intel.recommender import evaluate
from app.portfolio_intel.volatility import classify_market, stock_vol
from run_icare import ACCOUNT_KEY, CFG as ICARE_CFG, CorrelationCache, load_sectors
from app.utils import safe_float

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
EQ_STREAM = os.getenv("STREAM_EQ", "md:ticks:eq")
CANDLES_1M = os.getenv("STREAM_CANDLES_1M", "md:candles:1m")
EM_PREFIX = os.getenv("EXPECTED_MOVE_LATEST_PREFIX", "md:expected_move:latest:")
RANKING_PREFIX = os.getenv("RANKING_LATEST_PREFIX", "md:ranking:latest:")
EXPOSURE_KEY = os.getenv("PORTFOLIO_EXPOSURE_KEY", "md:portfolio:exposure")
EXEC_ACTIVE_KEY = os.getenv("EXEC_ACTIVE_KEY", "md:exec:active")
EXEC_STATE_PREFIX = os.getenv("EXEC_STATE_PREFIX", "md:exec:state:")
CB_STATE_KEY = os.getenv("CB_STATE_KEY", "md:circuit:state")
KILL_SWITCH_KEY = os.getenv("KILL_SWITCH_KEY", "md:control:kill_switch")
VIX_KEY = os.getenv("PI_VIX_KEY", "md:vix:latest")
VIX_SYMBOLS = {s.strip().upper() for s in os.getenv("PI_VIX_SYMBOLS", "INDIAVIX,INDIA VIX").split(",") if s.strip()}
INDEX_SYMBOL = os.getenv("PI_INDEX_SYMBOL", "NIFTY").strip().upper()

BREADTH_KEY = os.getenv("PI_BREADTH_KEY", "md:portfolio:breadth:latest")
VOL_KEY = os.getenv("PI_VOL_REGIME_KEY", "md:vol:regime:latest")
VOL_HISTORY_PREFIX = os.getenv("PI_VOL_HISTORY_PREFIX", "md:vol:history:")
INTEL_KEY = os.getenv("PI_INTEL_KEY", "md:portfolio:intel:latest")
INTEL_STREAM = os.getenv("STREAM_PORTFOLIO_INTEL", "md:portfolio:intel:stream")
MODEL_KEY = os.getenv("PI_MODEL_KEY", "md:portfolio:intel:model")

INTERVAL_SEC = float(os.getenv("PI_INTERVAL_SEC", "10"))
# correlation model for the candidate limit + stress clusters: ICARE's (daily returns > intraday > sector)
CORRELATION_ENABLED = os.getenv("PI_CORRELATION", "1").strip() == "1"
VOL_INTERVAL_SEC = float(os.getenv("PI_VOL_INTERVAL_SEC", "60"))
VOL_HISTORY_SAMPLE_SEC = float(os.getenv("PI_VOL_HISTORY_SAMPLE_SEC", "300"))
VOL_HISTORY_MAX = int(os.getenv("PI_VOL_HISTORY_MAX", "3000"))
CANDLE_SCAN = int(os.getenv("PI_CANDLE_SCAN", "20000"))
CANDIDATE_MAX_AGE_SEC = float(os.getenv("PI_CANDIDATE_MAX_AGE_SEC", "300"))
PORTFOLIO_RISK_LIMIT = os.getenv("PI_PORTFOLIO_RISK_LIMIT", "")
LATEST_TTL_SEC = int(os.getenv("PI_TTL_SEC", "900"))
OUT_MAXLEN = int(os.getenv("STREAM_MAXLEN_PORTFOLIO_INTEL", "50000"))
UNIVERSE_MODE = os.getenv("PI_UNIVERSE", "symbols").strip().lower()      # symbols | fo
HISTORY_KEEP_MS = 31 * 60_000
HISTORY_SAMPLE_MS = 5_000

CFG = IntelConfig.from_env()
log = setup_logger("portfolio_intel")


def _json(raw, default=None):
    if not raw:
        return default
    try:
        return json.loads(raw)
    except Exception:
        return default


def load_universe(mode: str = UNIVERSE_MODE) -> List[str]:
    if mode == "fo":
        try:
            d = json.loads((Path(__file__).resolve().parent / "fo_universe.json").read_text(encoding="utf-8"))
            return sorted(str(s).upper() for s in (d.get("active") or {}))
        except Exception:
            pass
    try:
        return load_symbols()
    except Exception:
        return []


class TickState:
    """Latest eq tick per symbol + sampled price history (in memory)."""

    def __init__(self) -> None:
        self.latest: Dict[str, dict] = {}
        self.hist: Dict[str, Deque[Tuple[int, float]]] = {}
        self.last_id = "$"

    def ingest(self, fields: dict) -> None:
        sym = str(fields.get("symbol") or "").strip().upper()
        if not sym:
            return
        self.latest[sym] = fields
        ltp, ts = safe_float(fields.get("ltp")), safe_float(fields.get("ts_recv")) or safe_float(fields.get("ts_ms"))
        if ltp is None or ltp <= 0 or ts is None:
            return
        h = self.hist.setdefault(sym, deque())
        if h and ts - h[-1][0] < HISTORY_SAMPLE_MS:
            h[-1] = (h[-1][0], ltp) if ts >= h[-1][0] else h[-1]
        else:
            h.append((int(ts), ltp))
        while h and h[-1][0] - h[0][0] > HISTORY_KEEP_MS:
            h.popleft()

    def seed(self, r, count: int = 20000) -> None:
        msgs = r.xrevrange(EQ_STREAM, "+", "-", count=count) or []
        if msgs:
            self.last_id = msgs[0][0]
        for _id, fields in reversed(msgs):
            self.ingest(fields)

    def poll(self, r, block_ms: int = 0) -> int:
        resp = r.xread({EQ_STREAM: self.last_id}, count=5000, block=block_ms or None) or []
        n = 0
        for _stream, msgs in resp:
            for msg_id, fields in msgs:
                self.last_id = msg_id
                self.ingest(fields)
                n += 1
        return n


def load_closes(r, symbols: List[str], bars: int) -> Dict[str, List[float]]:
    want = set(symbols)
    out: Dict[str, Dict[int, float]] = {}
    for _id, f in r.xrevrange(CANDLES_1M, "+", "-", count=CANDLE_SCAN) or []:
        sym = str(f.get("symbol") or "").upper()
        if sym not in want:
            continue
        d = out.setdefault(sym, {})
        if len(d) > bars:
            continue
        ts, c = safe_float(f.get("ts_ms")), safe_float(f.get("c"))
        if ts is not None and c is not None:
            d[int(ts)] = c
    return {s: [d[k] for k in sorted(d)] for s, d in out.items()}


def _history(r, key: str, field: str) -> List[float]:
    vals = []
    for raw in r.lrange(key, 0, VOL_HISTORY_MAX) or []:
        v = safe_float((_json(raw, {}) or {}).get(field))
        if v is not None:
            vals.append(v)
    return vals


def read_vix(r, ticks: TickState, now_ms: int) -> Optional[float]:
    doc = _json(r.get(VIX_KEY), {}) or {}
    ts = safe_float(doc.get("ts_ms"))
    v = safe_float(doc.get("value")) or safe_float(doc.get("ltp"))
    if v and (ts is None or now_ms - ts <= CFG.max_snapshot_age_sec * 1000):
        return v
    for s in VIX_SYMBOLS:
        t = ticks.latest.get(s)
        if t and (now_ms - (safe_float(t.get("ts_recv")) or 0)) <= CFG.max_snapshot_age_sec * 1000:
            return safe_float(t.get("ltp"))
    return None


def load_candidates(r, now_ms: int) -> List[dict]:
    out = []
    for key in r.scan_iter(match=f"{RANKING_PREFIX}*", count=500):
        doc = _json(r.get(key), {})
        if not isinstance(doc, dict):
            continue
        ts = safe_float(doc.get("rank_ts_ms")) or safe_float(doc.get("ts_ms"))
        if ts is None or now_ms - ts > CANDIDATE_MAX_AGE_SEC * 1000:
            continue
        out.append(doc)
    return out


def pending_exposure(state: dict, sym: str = "") -> dict:
    """md:exec:state doc -> {symbol, side, capital, risk} for the UNFILLED part of an executing entry."""
    cmd = state.get("command") or {}
    lot = safe_float(cmd.get("lot_size")) or 0.0
    target_units = (safe_float(state.get("target_lots")) or safe_float(cmd.get("recommended_lots")) or 0.0) * lot
    filled = sum(safe_float(f[1]) or 0.0 for f in state.get("fills") or [] if isinstance(f, (list, tuple)) and len(f) > 1)
    frac = 1.0 if target_units <= 0 else max(0.0, 1.0 - filled / target_units)
    return {
        "trade_id": state.get("trade_id"),
        "symbol": str(cmd.get("symbol") or sym).upper(),
        "side": str(cmd.get("side") or "").upper(),
        "capital": round((safe_float(cmd.get("margin_used")) or 0.0) * frac, 2),
        "risk": round((safe_float(cmd.get("expected_max_loss")) or 0.0) * frac, 2),
    }


def load_pending(r) -> List[dict]:
    out = []
    for tid, sym in (r.hgetall(EXEC_ACTIVE_KEY) or {}).items():
        st = _json(r.get(f"{EXEC_STATE_PREFIX}{tid}"), {}) or {}
        p = pending_exposure(st, sym) if st else {"trade_id": tid, "symbol": str(sym).upper(), "side": "",
                                                    "capital": 0.0, "risk": 0.0}
        p["trade_id"] = p.get("trade_id") or tid
        out.append(p)
    return out


def risk_limits() -> dict:
    lim = {
        "max_open_trades": ICARE_CFG.max_open_trades,
        "max_portfolio_risk_pct": ICARE_CFG.max_portfolio_risk_pct,
        "max_risk_per_trade": ICARE_CFG.max_risk_per_trade,
        "max_risk_pct": ICARE_CFG.max_risk_pct,
        "max_lots_per_trade": ICARE_CFG.max_lots_per_trade,
    }
    if safe_float(PORTFOLIO_RISK_LIMIT) is not None:
        lim["portfolio_risk_limit"] = safe_float(PORTFOLIO_RISK_LIMIT)
    return lim


class Engine:
    def __init__(self, universe: List[str], sectors: Dict[str, str]) -> None:
        self.universe = universe
        self.sectors = sectors
        self.ticks = TickState()
        self.corr = CorrelationCache(sectors) if CORRELATION_ENABLED else None
        self.series: Deque[Tuple[int, Optional[float], Optional[float]]] = deque()
        self.vol: dict = {}
        self.last_vol_ms = 0
        self.last_sample_ms = 0

    def volatility(self, r, now_ms: int, candidates: List[dict]) -> dict:
        closes = load_closes(r, self.universe, CFG.rv_window_bars + 1)
        sample = now_ms - self.last_sample_ms >= VOL_HISTORY_SAMPLE_SEC * 1000
        per: Dict[str, dict] = {}
        for sym in self.universe:
            iv = safe_float((_json(r.get(f"{EM_PREFIX}{sym}"), {}) or {}).get("implied_volatility"))
            hkey = f"{VOL_HISTORY_PREFIX}{sym}"
            s = stock_vol(closes.get(sym) or [], iv, _history(r, hkey, "rv"), _history(r, hkey, "iv"), CFG)
            if s["rv"] is None and s["iv"] is None:
                continue
            per[sym] = s
            if sample:
                r.lpush(hkey, json.dumps({"ts_ms": now_ms, "rv": s["rv"], "iv": s["iv"]}, separators=(",", ":")))
                r.ltrim(hkey, 0, VOL_HISTORY_MAX - 1)
        vix = read_vix(r, self.ticks, now_ms)
        vkey = f"{VOL_HISTORY_PREFIX}_VIX"
        vix_hist = _history(r, vkey, "vix")
        if sample and vix:
            r.lpush(vkey, json.dumps({"ts_ms": now_ms, "vix": vix}, separators=(",", ":")))
            r.ltrim(vkey, 0, VOL_HISTORY_MAX - 1)
        if sample:
            self.last_sample_ms = now_ms
        spreads = [x for x in (safe_float(c.get("spread_pct")) for c in candidates) if x is not None]
        out = classify_market(per, vix, vix_hist, CFG, self.sectors, spreads, now_ms)
        out["per_stock"] = per
        return out

    def run_once(self, r, now_ms: int) -> dict:
        candidates = load_candidates(r, now_ms)
        idx_tick = self.ticks.latest.get(INDEX_SYMBOL)
        idx = safe_float(idx_tick.get("ltp")) if idx_tick and now_ms - (safe_float(idx_tick.get("ts_recv")) or 0) <= \
            CFG.fresh_max_age_sec * 1000 else None
        breadth = compute_breadth(self.ticks.latest, self.universe, self.sectors, now_ms, CFG,
                                  {k: list(v) for k, v in self.ticks.hist.items()}, candidates,
                                  list(self.series), idx)
        self.series.append((now_ms, breadth["index_level"], breadth["breadth_pct"]))
        while self.series and now_ms - self.series[0][0] > CFG.divergence_lookback_min * 60_000 * 2:
            self.series.popleft()
        if not self.vol or now_ms - self.last_vol_ms >= VOL_INTERVAL_SEC * 1000:
            self.vol = self.volatility(r, now_ms, candidates)
            self.last_vol_ms = now_ms
        vol = dict(self.vol)
        vol_pub = {k: v for k, v in vol.items() if k != "per_stock"}
        vol_pub["per_stock"] = {s: {k: d.get(k) for k in ("rv", "iv", "percentile", "regime")}
                                for s, d in (vol.get("per_stock") or {}).items()}
        kill = str(r.get(KILL_SWITCH_KEY) or "").strip() == "1"
        circuit = dict(_json(r.get(CB_STATE_KEY), {}) or {}, kill_switch=kill)
        model = _json(r.get(MODEL_KEY), None)
        exposure, pending = _json(r.get(EXPOSURE_KEY), {}) or {}, load_pending(r)
        corr_model = None
        if self.corr is not None:
            syms = set(self.universe) | {str(c.get("symbol") or "").upper() for c in candidates} \
                | {str(p.get("symbol") or "").upper() for p in (exposure.get("positions") or []) + pending}
            try:
                corr_model = self.corr.get(r, sorted(s for s in syms if s), now_ms)
            except Exception as e:      # never stop the cycle: the sector rule still applies
                log.warning("CORRELATION unavailable (%s): sector rule only", e)
        snap = evaluate({"breadth": breadth, "volatility": vol_pub}, candidates,
                        exposure, pending, _json(r.get(ACCOUNT_KEY), {}) or {},
                        risk_limits(), model, circuit, CFG, now_ms, self.sectors, corr_model=corr_model)
        r.set(BREADTH_KEY, json.dumps(breadth, separators=(",", ":")), ex=LATEST_TTL_SEC)
        r.set(VOL_KEY, json.dumps(vol_pub, separators=(",", ":")), ex=LATEST_TTL_SEC)
        doc = json.dumps(snap, separators=(",", ":"))
        r.set(INTEL_KEY, doc, ex=LATEST_TTL_SEC)
        r.xadd(INTEL_STREAM, stream_fields(snap, breadth, vol_pub, doc), maxlen=OUT_MAXLEN, approximate=True)
        return snap


def stream_fields(snap: dict, breadth: dict, vol: dict, doc: str) -> Dict[str, str]:
    def s(v) -> str:
        return "" if v is None else str(v)
    cov = breadth.get("coverage") or {}
    return {
        "ts_ms": s(snap["ts_ms"]), "decision": snap["decision"], "reasons": json.dumps(snap["reasons"]),
        "model_version": snap["model_version"], "recommended_positions": s(snap["recommended_positions"]),
        "eligible_candidates": s(snap["eligible_candidates"]),
        "breadth_pct": s(breadth.get("breadth_pct")), "ad_ratio": s(breadth.get("ad_ratio")),
        "advancing": s(breadth.get("advancing")), "declining": s(breadth.get("declining")),
        "unchanged": s(breadth.get("unchanged")), "coverage_pct": s(cov.get("coverage_pct")),
        "participation": s(breadth.get("participation")),
        "divergence": s((breadth.get("divergence") or {}).get("type")),
        "breadth_5m": s(((breadth.get("short_term") or {}).get("5m") or {}).get("breadth_pct")),
        "vol_regime": s(vol.get("regime")), "vol_percentile": s(vol.get("composite_percentile")),
        "vix": s(((vol.get("components") or {}).get("vix") or {}).get("value")),
        "deployable": s((snap.get("capital") or {}).get("deployable")),
        "risk_remaining": s((snap.get("risk") or {}).get("remaining")),
        "stress_loss": s((snap.get("stress") or {}).get("stress_loss")),
        "cluster_loss": s((snap.get("stress") or {}).get("cluster_loss")),
        "data": doc,
    }


def main():
    r = redis.from_url(REDIS_URL, decode_responses=True)
    universe = load_universe()
    eng = Engine(universe, load_sectors())
    eng.ticks.seed(r)
    log.info("START universe=%d (%s) every %ss -> %s %s %s + %s", len(universe), UNIVERSE_MODE, INTERVAL_SEC,
             BREADTH_KEY, VOL_KEY, INTEL_KEY, INTEL_STREAM)
    next_t = 0.0
    while True:
        try:
            eng.ticks.poll(r, block_ms=500)
            if time.time() >= next_t:
                next_t = time.time() + INTERVAL_SEC
                snap = eng.run_once(r, int(time.time() * 1000))
                m = snap["market"]
                log.info("LOGIC decision=%s n=%s cov=%s breadth=%s regime=%s deployable=%s reasons=%s",
                         snap["decision"], snap["recommended_positions"], m["coverage_pct"], m["breadth_pct"],
                         m["regime"], snap["capital"]["deployable"], snap["reasons"])
        except Exception as e:
            log.warning("ERROR %s", e)
            time.sleep(1.0)


if __name__ == "__main__":
    main()
