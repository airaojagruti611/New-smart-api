"""
Module 16/17 — Circuit Breaker fault monitor (pure logic, no I/O). Spec §17.2.5.

Each check returns app.circuit_breaker.Finding objects; the runner feeds them into the same
state machine as the loss caps. Severity policy:

  STALE_FEED            feed silent > feed_stale_sec (market hours) -> WARNING + entry block;
                        > feed_dead_sec -> CRITICAL (TRADING_HALTED)
  INVALID_PRICE         NaN / inf / <= 0 in recent ticks -> WARNING + entry block
                        (invalid data must not generate trades; the module's own fallback applies)
  CROSSED_BOOK          bid > ask (often a transient depth snapshot) -> WARNING only
  INVALID_POSITION_DATA NaN / negative qty or premium on an open position -> CRITICAL fault
                        (the loss caps cannot be computed)
  CLOCK_SKEW            local clock vs Redis server / exchange timestamps -> WARNING + entry block
  OUT_OF_ORDER_TS       exchange timestamps going backwards for one instrument -> WARNING
  LOT_SIZE_VIOLATION    position / order quantity not a positive whole number of lots -> CRITICAL
  EXIT_ENGINE_STOPPED   open position whose exit-engine state is missing / stale -> CRITICAL fault
  RISK_ENGINE_STOPPED   ICARE heartbeat silent (market hours) -> WARNING + entry block; long -> CRITICAL
  DUPLICATE_COMMAND     the same entry command / order id seen twice -> CRITICAL
  DUPLICATE_EXIT        two live exit state machines for one position -> CRITICAL fault
"""

from __future__ import annotations

import math
from typing import Dict, Iterable, List, Optional

from app.circuit_breaker import (EXIT_TERMINAL, SEV_CRITICAL, SEV_WARNING, CircuitConfig, Finding)


def _num(v) -> Optional[float]:
    """float(v) or None when empty; NaN / inf are returned as-is so they can be flagged."""
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return float("nan")


def _bad(x: Optional[float], allow_zero: bool = False) -> bool:
    if x is None:
        return False
    if not math.isfinite(x):
        return True
    return x < 0 or (x == 0 and not allow_zero)


def check_feed(cfg: CircuitConfig, now_ms: int, last_ms: Dict[str, Optional[int]], market_open: bool,
               watch_since_ms: Optional[int] = None) -> List[Finding]:
    """last_ms: feed name (md:ticks:eq / md:ticks:opt) -> newest message time (None = empty stream).

    Entry BLOCK (non-latching WARNING) uses the REAL tick age: no new trade without a live feed.
    The latched halt (CRITICAL) needs the feed silent > feed_dead_sec counted from the LATER of
    the newest tick and watch_since_ms (when this breaker started watching), so ticks left over
    from an earlier session cannot latch a whole-day halt when the pipeline starts mid-session
    (2026-12-04: tripped 1 s after a 12:11 start and blocked the rest of the day)."""
    if not market_open:
        return []
    out: List[Finding] = []
    for name, ts in sorted(last_ms.items()):
        sev, detail = _silence(now_ms, ts, cfg.feed_stale_sec, cfg.feed_dead_sec, watch_since_ms)
        if sev:
            out.append(Finding("STALE_FEED", sev, detail, name, block=sev == SEV_WARNING))
    return out


def _silence(now_ms: int, ts: Optional[int], stale_sec: float, dead_sec: float,
             watch_since_ms: Optional[int]) -> tuple:
    """(severity or "", detail) for a source last heard at `ts` (None = never)."""
    age = None if ts is None else (now_ms - ts) / 1000.0
    if age is not None and age <= stale_sec:
        return "", ""
    since = ts if watch_since_ms is None else max(ts or 0, watch_since_ms)
    silent = None if since is None else (now_ms - since) / 1000.0
    txt = "never" if age is None else f"{age:.0f}s"
    if silent is None or silent > dead_sec:
        return SEV_CRITICAL, f"age={txt}"
    return SEV_WARNING, f"age={txt}" + ("" if silent == age else f" (watching {silent:.0f}s)")


def check_risk_engine(cfg: CircuitConfig, now_ms: int, heartbeat_ms: Optional[int], market_open: bool,
                      watch_since_ms: Optional[int] = None) -> List[Finding]:
    """Risk Management (ICARE) liveness from its heartbeat key (run_icare.py writes it every loop).
    Spec §2.5: a missing Risk Management response must stop trading. Silent > risk_stale_sec ->
    WARNING + entry block (non-latching: clears when ICARE is back); silent > risk_dead_sec since
    the later of the heartbeat and the breaker start -> CRITICAL (latched halt; no false trip right
    after a restart)."""
    if not market_open:
        return []
    sev, detail = _silence(now_ms, heartbeat_ms, cfg.risk_stale_sec, cfg.risk_dead_sec, watch_since_ms)
    if not sev:
        return []
    return [Finding("RISK_ENGINE_STOPPED", sev, "icare heartbeat " + detail, "icare", block=sev == SEV_WARNING)]


def check_prices(ticks: Iterable[dict], positions: Iterable[dict]) -> List[Finding]:
    """ticks: recent md:ticks:* payloads; positions: md:position:open:* docs."""
    out: List[Finding] = []
    bad_tick, crossed = [], []
    for t in ticks:
        name = str(t.get("tradingsymbol") or t.get("symbol") or t.get("token") or "?")
        ltp, bid, ask = _num(t.get("ltp")), _num(t.get("bid")), _num(t.get("ask"))
        if _bad(ltp) or _bad(bid, allow_zero=True) or _bad(ask, allow_zero=True):
            bad_tick.append(f"{name}:ltp={t.get('ltp')},bid={t.get('bid')},ask={t.get('ask')}")
        elif bid and ask and bid > ask:
            crossed.append(f"{name}:bid={bid:g}>ask={ask:g}")
    if bad_tick:
        out.append(Finding("INVALID_PRICE", SEV_WARNING, "; ".join(bad_tick[:5]) + (" …" if len(bad_tick) > 5 else ""),
                           block=True))
    if crossed:                  # can be a transient depth snapshot: flagged, the executor's own quote checks apply
        out.append(Finding("CROSSED_BOOK", SEV_WARNING, "; ".join(crossed[:5]) + (" …" if len(crossed) > 5 else "")))
    for p in positions:
        tid = str(p.get("trade_id") or p.get("tradingsymbol") or "")
        qty, entry, last = _num(p.get("qty")), _num(p.get("entry_premium")), _num(p.get("last_premium"))
        if qty is None or _bad(qty, allow_zero=True) or entry is None or _bad(entry) or _bad(last):
            out.append(Finding("INVALID_POSITION_DATA", SEV_CRITICAL,
                               f"qty={p.get('qty')} entry={p.get('entry_premium')} last={p.get('last_premium')}", tid))
    return out


def check_clock(cfg: CircuitConfig, now_ms: int, server_ms: Optional[int], ticks: Iterable[dict]) -> List[Finding]:
    """
    server_ms: Redis TIME (another clock on the same host / LAN). ticks: recent ticks with
    ts_recv (our clock at receipt) and ts_exch (exchange clock). Exchange time ahead of our
    receive time by more than the skew = our clock is behind; timestamps going backwards
    for one instrument = out-of-order data.
    """
    out: List[Finding] = []
    lim = cfg.max_clock_skew_sec * 1000
    if server_ms is not None and abs(now_ms - server_ms) > lim:
        out.append(Finding("CLOCK_SKEW", SEV_WARNING, f"local-redis={(now_ms - server_ms) / 1000:.1f}s", "redis",
                           block=True))
    ahead = 0
    last_by: Dict[str, float] = {}
    backwards = []
    for t in ticks:
        recv, exch = _num(t.get("ts_recv")), _num(t.get("ts_exch"))
        if exch is None or not math.isfinite(exch) or exch <= 0:
            continue
        if exch < 1e11:                      # epoch seconds -> ms
            exch *= 1000.0
        if recv and math.isfinite(recv) and exch - recv > lim:
            ahead += 1
        name = str(t.get("token") or t.get("tradingsymbol") or t.get("symbol") or "")
        if name in last_by and exch < last_by[name] - 1000:
            backwards.append(name)
        last_by[name] = max(exch, last_by.get(name, exch))
    if ahead:
        out.append(Finding("CLOCK_SKEW", SEV_WARNING, f"{ahead} ticks stamped ahead of local receive time", "exchange",
                           block=True))
    if backwards:
        out.append(Finding("OUT_OF_ORDER_TS", SEV_WARNING, f"{len(backwards)} instruments: {','.join(sorted(set(backwards))[:5])}"))
    return out


def lot_violation(qty: float, lot_size: float) -> Optional[str]:
    if not math.isfinite(qty) or qty <= 0:
        return f"qty={qty}"
    if not math.isfinite(lot_size) or lot_size <= 0:
        return f"lot_size={lot_size}"
    lots = qty / lot_size
    if abs(lots - round(lots)) > 1e-6:
        return f"qty={qty:g} not a multiple of lot_size={lot_size:g}"
    return None


def check_lots(positions: Iterable[dict], orders: Iterable[dict], lot_sizes: Dict[str, float]) -> List[Finding]:
    """
    positions: open positions (qty, lot_size). orders: md:exec ORDER_PLACED / EXIT_ORDER_PLACED
    events {trade_id, tradingsymbol, qty}; lot_sizes: tradingsymbol -> lot size (from positions /
    executor commands). Unknown lot sizes are not guessed.
    """
    out: List[Finding] = []
    for p in positions:
        ls = _num(p.get("lot_size"))
        if ls is None or (_num(p.get("qty")) or 0) <= 0:
            continue
        why = lot_violation(_num(p.get("qty")) or 0.0, ls)
        if why:
            out.append(Finding("LOT_SIZE_VIOLATION", SEV_CRITICAL, f"position {why}", str(p.get("trade_id") or "")))
    for o in orders:
        ls = lot_sizes.get(str(o.get("tradingsymbol") or ""))
        q = _num(o.get("qty"))
        if not ls or q is None:
            continue
        why = lot_violation(q, ls)
        if why:
            out.append(Finding("LOT_SIZE_VIOLATION", SEV_CRITICAL, f"{o.get('event') or 'order'} {why}",
                               str(o.get("trade_id") or o.get("order_id") or "")))
    return out


def check_exit_engine(cfg: CircuitConfig, now_ms: int, positions: Iterable[dict],
                      engine_ms: Dict[str, Optional[int]], market_open: bool) -> List[Finding]:
    """
    engine_ms: trade_id -> last time the exit engine touched that position (md:tsl:state updated_ms);
    a missing entry = never. Positions younger than the max age are skipped (engine not caught up yet).
    """
    if not market_open or cfg.exit_engine_max_age_sec <= 0:
        return []
    lim = cfg.exit_engine_max_age_sec * 1000
    out: List[Finding] = []
    for p in positions:
        tid = str(p.get("trade_id") or "")
        if not tid or (_num(p.get("qty")) or 0) <= 0:
            continue
        opened = int(_num(p.get("entry_ts_ms")) or 0)
        if opened and now_ms - opened < lim:
            continue
        ts = engine_ms.get(tid)
        if ts is None or now_ms - ts > lim:
            age = "never" if ts is None else f"{(now_ms - ts) / 1000:.0f}s"
            out.append(Finding("EXIT_ENGINE_STOPPED", SEV_CRITICAL, f"open position not managed, last={age}", tid))
    return out


def check_duplicates(exec_events: Iterable[dict], exit_states: Iterable[dict],
                     exec_states: Iterable[dict] = ()) -> List[Finding]:
    """
    Duplicate execution risk:
      - one md:icare approval (command.source_id) executed under two trade_ids -> CRITICAL
      - one order id placed twice -> CRITICAL
      - two live exit machines for the same position -> CRITICAL fault (DUPLICATE_EXIT)
      - COMMAND logged twice for one trade_id (replay / restart loop) -> WARNING
    """
    out: List[Finding] = []
    by_src: Dict[str, List[str]] = {}
    for st in exec_states:
        cmd = st.get("command") if isinstance(st.get("command"), dict) else {}
        src = str(cmd.get("source_id") or "")
        if src:
            by_src.setdefault(src, []).append(str(st.get("trade_id") or ""))
    for src, tids in sorted(by_src.items()):
        if len(set(tids)) > 1:
            out.append(Finding("DUPLICATE_COMMAND", SEV_CRITICAL, f"approval executed as {','.join(sorted(set(tids)))}",
                               src))
    cmds: Dict[str, int] = {}
    placed: Dict[str, int] = {}
    for e in exec_events:
        ev = e.get("event")
        if ev == "COMMAND" and e.get("trade_id"):
            cmds[str(e["trade_id"])] = cmds.get(str(e["trade_id"]), 0) + 1
        elif ev in ("ORDER_PLACED", "EXIT_ORDER_PLACED") and e.get("order_id"):
            placed[str(e["order_id"])] = placed.get(str(e["order_id"]), 0) + 1
    for tid, n in sorted(cmds.items()):
        if n > 1:
            out.append(Finding("DUPLICATE_COMMAND", SEV_WARNING, f"COMMAND x{n}", tid))
    for oid, n in sorted(placed.items()):
        if n > 1:
            out.append(Finding("DUPLICATE_COMMAND", SEV_CRITICAL, f"order placed x{n}", oid))
    live: Dict[str, List[str]] = {}
    for xs in exit_states:
        if xs.get("status") in EXIT_TERMINAL:
            continue
        live.setdefault(str(xs.get("position_trade_id") or ""), []).append(str(xs.get("exit_id") or ""))
    for tid, ids in sorted(live.items()):
        if tid and len(ids) > 1:
            out.append(Finding("DUPLICATE_EXIT", SEV_CRITICAL, f"{len(ids)} live exits: {','.join(ids)}", tid))
    return out
