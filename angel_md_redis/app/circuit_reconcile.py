"""
Module 16/17 — three-way broker reconciliation + cancel verification (spec §17.2.3, §17.2.6).

Compares three records:
  1. Option Rider's internal ledger   md:position:open:* (journal) + executor entry / exit states
  2. orders and fills at the broker   BrokerSnapshot.orders
  3. positions at the broker          BrokerSnapshot.positions (net qty per tradingsymbol)

and reports the spec's dangerous mismatches as Findings:

  ENTRY_UNCONFIRMED            algo has a position, broker has no fill and no position
  BROKER_POSITION_MISSING      algo has a position, broker filled it but now shows zero
  UNEXPECTED_BROKER_POSITION   broker holds qty the algo never recorded            (critical fault)
  BROKER_HOLDS_CLOSED_POSITION algo closed it, broker still holds qty             (critical fault)
  BROKER_SHORT_POSITION        negative net qty (we only BUY options)            (critical fault)
  POSITION_QTY_MISMATCH        both hold it, quantities differ
  UNKNOWN_BROKER_ORDER         an order at the broker that no internal record knows
  FILL_MISMATCH                same order, different filled quantity
  ORDER_NOT_AT_BROKER          internal working order not in the broker book (state unknown, WARNING)

A timeout or a cancel request is never treated as proof: verify_cancellations() flags entry
orders still working after the kill switch (CANCEL_UNCONFIRMED) until the broker / executor
reports them terminal.

Broker sources (same snapshot shape):
  AngelBrokerView   SmartAPI orderBook() + position()   (live only — disabled until static IP)
  ledger_snapshot   paper / shadow: the simulated broker IS the internal ledger, so position
                    checks are trivially consistent and only order-level checks are meaningful
  StubBroker        settable records for tests / drills (simulated API failures, partial fills)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Tuple

from app.circuit_breaker import (ENTRY_TERMINAL, EXIT_TERMINAL, SEV_CRITICAL, SEV_WARNING, CircuitConfig,
                                 Finding, _f)

_ANGEL_STATUS = {
    "complete": "COMPLETE", "cancelled": "CANCELLED", "rejected": "REJECTED",
    "open": "OPEN", "open pending": "OPEN", "modified": "OPEN", "modify pending": "OPEN",
    "validation pending": "OPEN", "put order req received": "OPEN", "trigger pending": "OPEN",
    "cancel pending": "OPEN",
}


@dataclass(frozen=True)
class BrokerOrder:
    order_id: str               # our id (ordertag) when known, else the broker id
    broker_id: str
    tradingsymbol: str
    side: str                   # BUY / SELL
    qty: float
    filled: float
    status: str                 # OPEN / COMPLETE / CANCELLED / REJECTED


@dataclass(frozen=True)
class BrokerSnapshot:
    ok: bool
    source: str
    orders: Tuple[BrokerOrder, ...] = ()
    positions: Dict[str, float] = field(default_factory=dict)
    error: str = ""
    authoritative: bool = True   # False = positions mirror the ledger (paper / shadow)


@dataclass(frozen=True)
class ReconResult:
    ok: bool
    findings: Tuple[Finding, ...]
    pending_orders: int
    source: str
    detail: str = ""

    def to_dict(self) -> dict:
        return {"ok": self.ok, "source": self.source, "pending_orders": self.pending_orders, "detail": self.detail,
                "findings": [f.to_dict() for f in self.findings]}


# ── broker sources ───────────────────────────────────────────────────────────
def _tag(order_id: str) -> str:
    return order_id[-20:]                      # same as app.order_executor.broker._tag


def normalize_angel(book: Iterable[dict], positions: Iterable[dict], tags: Dict[str, str]) -> BrokerSnapshot:
    """SmartAPI orderBook()['data'] + position()['data'] -> snapshot. tags: ordertag -> our order id."""
    orders = []
    for o in book or []:
        st = _ANGEL_STATUS.get(str(o.get("status") or o.get("orderstatus") or "").lower(), "OPEN")
        tag = str(o.get("ordertag") or "")
        orders.append(BrokerOrder(tags.get(tag, tag or str(o.get("orderid") or "")), str(o.get("orderid") or ""),
                                  str(o.get("tradingsymbol") or ""), str(o.get("transactiontype") or "").upper(),
                                  _f(o.get("quantity")), _f(o.get("filledshares")), st))
    pos: Dict[str, float] = {}
    for p in positions or []:
        t = str(p.get("tradingsymbol") or "")
        if t:
            pos[t] = pos.get(t, 0.0) + _f(p.get("netqty"))
    return BrokerSnapshot(True, "angel", tuple(orders), {k: v for k, v in pos.items() if abs(v) > 1e-9})


class AngelBrokerView:
    """Read-only SmartAPI view (orderBook + position). Never places, modifies or cancels."""

    def __init__(self, api):
        self.api = api

    def snapshot(self, tags: Dict[str, str]) -> BrokerSnapshot:
        try:
            book = (self.api.orderBook() or {}).get("data") or []
            pos = (self.api.position() or {}).get("data") or []
        except Exception as e:                  # a failed read is NOT "no orders": recovery stays blocked
            return BrokerSnapshot(False, "angel", error=f"BROKER_READ_FAILED:{e}")
        return normalize_angel(book, pos, tags)


def internal_orders(exec_states: Iterable[dict], exit_states: Iterable[dict]) -> List[dict]:
    """Every order the executor sent: {order_id, tsym, side, qty, filled, working, trade_id}."""
    out = []
    for kind, states in (("BUY", exec_states), ("SELL", exit_states)):
        for st in states:
            tsym = str(st.get("tradingsymbol") or (st.get("command") or {}).get("tradingsymbol") or "")
            fills: Dict[str, float] = {}
            for f in st.get("fills") or []:
                if isinstance(f, (list, tuple)) and len(f) > 3:
                    fills[str(f[3])] = fills.get(str(f[3]), 0.0) + _f(f[1])
            work = str((st.get("working") or {}).get("order_id") or "")
            term = st.get("status") in (ENTRY_TERMINAL | EXIT_TERMINAL)
            for o in st.get("orders") or []:
                oid = str(o.get("order_id") or "")
                if oid:
                    out.append({"order_id": oid, "tsym": tsym, "side": str(o.get("side") or kind).upper(),
                                "qty": _f(o.get("qty")), "filled": fills.get(oid, 0.0),
                                "working": oid == work and not term,
                                "trade_id": str(st.get("trade_id") or st.get("position_trade_id") or "")})
    return out


def ledger_snapshot(positions: Iterable[dict], exec_states: Iterable[dict], exit_states: Iterable[dict],
                    source: str = "paper") -> BrokerSnapshot:
    """Paper / shadow: the simulated broker's records are the executor's own (no independent truth)."""
    orders = tuple(BrokerOrder(o["order_id"], o["order_id"], o["tsym"], o["side"], o["qty"], o["filled"],
                               "OPEN" if o["working"] else ("COMPLETE" if o["filled"] >= o["qty"] > 0 else "CANCELLED"))
                   for o in internal_orders(exec_states, exit_states))
    pos: Dict[str, float] = {}
    for p in positions:
        t = str(p.get("tradingsymbol") or "")
        if t and _f(p.get("qty")) > 0:
            pos[t] = pos.get(t, 0.0) + _f(p.get("qty"))
    return BrokerSnapshot(True, source, orders, pos, authoritative=False)


@dataclass
class StubBroker:
    """Settable broker for tests and failure drills (fail=True simulates an API outage)."""
    orders: List[BrokerOrder] = field(default_factory=list)
    positions: Dict[str, float] = field(default_factory=dict)
    fail: bool = False

    def snapshot(self, tags: Dict[str, str]) -> BrokerSnapshot:
        if self.fail:
            return BrokerSnapshot(False, "stub", error="BROKER_READ_FAILED:stub outage")
        return BrokerSnapshot(True, "stub", tuple(self.orders), dict(self.positions))


# ── reconciliation ───────────────────────────────────────────────────────────
def reconcile(cfg: CircuitConfig, now_ms: int, positions: List[dict], exec_states: List[dict],
              exit_states: List[dict], snap: BrokerSnapshot, closed_tsyms: Iterable[str] = ()) -> ReconResult:
    if not snap.ok:
        f = Finding("BROKER_UNAVAILABLE", SEV_CRITICAL, snap.error or "broker read failed", snap.source)
        return ReconResult(False, (f,), 0, snap.source, snap.error)
    out: List[Finding] = []
    tol, grace = cfg.qty_tolerance, cfg.mismatch_grace_sec * 1000
    closed = set(closed_tsyms)
    mine: Dict[str, float] = {}
    young, busy = set(), set()
    for p in positions:
        t = str(p.get("tradingsymbol") or "")
        if not t:
            continue
        mine[t] = mine.get(t, 0.0) + max(_f(p.get("qty")), 0.0)
        if now_ms - int(_f(p.get("entry_ts_ms"))) < grace:
            young.add(t)
    for st in exec_states:                  # an entry still working / just finished: journal not caught up yet
        t = str((st.get("command") or {}).get("tradingsymbol") or st.get("tradingsymbol") or "")
        fin = int(_f(st.get("finished_ms")))
        if st.get("status") not in ENTRY_TERMINAL or (fin and now_ms - fin < grace):
            young.add(t)
    for xs in exit_states:                  # an exit working / just finished: broker qty moves first
        fin = int(_f(xs.get("finished_ms")))
        if xs.get("status") not in EXIT_TERMINAL or (fin and now_ms - fin < grace):
            busy.add(str(xs.get("tradingsymbol") or ""))
    if snap.authoritative:
        bought: Dict[str, float] = {}
        for o in snap.orders:
            if o.side == "BUY":
                bought[o.tradingsymbol] = bought.get(o.tradingsymbol, 0.0) + o.filled
        for t in sorted(set(mine) | set(snap.positions)):
            i, b = mine.get(t, 0.0), snap.positions.get(t, 0.0)
            if b < -tol:
                out.append(Finding("BROKER_SHORT_POSITION", SEV_CRITICAL, f"broker net={b:g}", t))
                continue
            if t in young or t in busy:
                continue
            if i > tol and abs(b) <= tol:
                code = "ENTRY_UNCONFIRMED" if bought.get(t, 0.0) <= tol else "BROKER_POSITION_MISSING"
                out.append(Finding(code, SEV_CRITICAL, f"internal={i:g} broker=0", t))
            elif i <= tol and b > tol:
                code = "BROKER_HOLDS_CLOSED_POSITION" if t in closed else "UNEXPECTED_BROKER_POSITION"
                out.append(Finding(code, SEV_CRITICAL, f"internal=0 broker={b:g}", t))
            elif abs(i - b) > tol:
                out.append(Finding("POSITION_QTY_MISMATCH", SEV_CRITICAL, f"internal={i:g} broker={b:g}", t))
    ours = {o["order_id"]: o for o in internal_orders(exec_states, exit_states)}
    tags = {_tag(k): k for k in ours}
    seen = set()
    for o in snap.orders:
        oid = o.order_id if o.order_id in ours else tags.get(_tag(o.order_id), "")
        if not oid:
            out.append(Finding("UNKNOWN_BROKER_ORDER", SEV_CRITICAL,
                               f"{o.side} {o.tradingsymbol} qty={o.qty:g} filled={o.filled:g} status={o.status}",
                               o.broker_id or o.order_id))
            continue
        seen.add(oid)
        mine_o = ours[oid]
        if o.status != "OPEN" and not mine_o["working"] and abs(o.filled - mine_o["filled"]) > tol:
            out.append(Finding("FILL_MISMATCH", SEV_CRITICAL, f"internal filled={mine_o['filled']:g} broker={o.filled:g}",
                               mine_o["trade_id"] or oid))
    for oid, o in ours.items():
        if o["working"] and oid not in seen:
            out.append(Finding("ORDER_NOT_AT_BROKER", SEV_WARNING, f"{o['side']} {o['tsym']} working internally", oid))
    pending = sum(1 for o in snap.orders if o.status == "OPEN") + sum(
        1 for oid, o in ours.items() if o["working"] and oid not in seen)
    crit = [f for f in out if f.severity == SEV_CRITICAL]
    detail = ";".join(f"{f.code}:{f.key}" for f in crit)
    return ReconResult(not crit, tuple(out), pending, snap.source, detail)


def verify_cancellations(cfg: CircuitConfig, now_ms: int, kill_ms: int, exec_states: Iterable[dict],
                         snap: Optional[BrokerSnapshot] = None) -> Tuple[List[Finding], List[str]]:
    """
    After the kill switch (kill_ms), every pending ENTRY must be confirmed terminal: by the executor
    state and, when a broker snapshot is available, by the broker's own order status.
    Returns (findings, still-pending trade_ids / order ids).
    """
    if not kill_ms:
        return [], []
    pending = []
    for st in exec_states:
        if st.get("status") not in ENTRY_TERMINAL:
            pending.append(str(st.get("trade_id") or ""))
    if snap is not None and snap.ok:
        pending += [o.broker_id or o.order_id for o in snap.orders if o.side == "BUY" and o.status == "OPEN"]
    pending = sorted(set(p for p in pending if p))
    if pending and now_ms - kill_ms >= cfg.cancel_verify_sec * 1000:
        return [Finding("CANCEL_UNCONFIRMED", SEV_CRITICAL,
                        f"{len(pending)} entry orders still working {(now_ms - kill_ms) / 1000:.0f}s after the kill switch",
                        ",".join(pending[:5]))], pending
    return [], pending

