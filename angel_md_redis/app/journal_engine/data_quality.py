"""
Journal data-quality validator (spec Module 20 §7 journal_data_quality, §8 step 2, §11).

check_trade() runs when a trade is finalised and returns issues instead of silently
accepting a bad reconstruction:
  NO_SNAPSHOTS            no in-trade snapshot at all
  MISSING_ENTRY_SNAPSHOT  first snapshot later than gap_sec after entry
  SNAPSHOT_GAP            two consecutive in-trade snapshots further apart than gap_sec
  STALE_QUOTES            snapshots whose quote was older than the age limit
  MISSING_BID             snapshots without a bid
  NON_MONOTONIC_TS        snapshot timestamps going backwards, or exit before entry
  DUPLICATE_FILL          the same broker fill / exec trade id recorded twice
  CONTRACT_MISMATCH       a snapshot or event for another tradingsymbol
  ENTRY_OUTSIDE_BOOK      entry price outside the bid..ask seen at entry (beyond tolerance)
  EXIT_QTY_MISMATCH       exited quantity != entered quantity (partial-fill reconstruction)
Severity: ERROR (reconstruction unreliable -> excluded from learning), WARN otherwise.
"""

from __future__ import annotations

from collections import Counter
from typing import List, Optional, Sequence

ERROR = "ERROR"
WARN = "WARN"
EXCLUDING = {"NO_SNAPSHOTS", "NON_MONOTONIC_TS", "CONTRACT_MISMATCH", "EXIT_QTY_MISMATCH"}


def _f(v) -> Optional[float]:
    try:
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


def issue(check: str, detail: str, ts_ms: Optional[int] = None, severity: Optional[str] = None) -> dict:
    return {"check": check, "severity": severity or (ERROR if check in EXCLUDING else WARN),
            "detail": detail, "ts_ms": ts_ms}


def check_trade(trade: dict, snapshots: Sequence[dict], events: Sequence[dict], gap_sec: float,
                book_tol_pct: float = 1.0) -> List[dict]:
    out: List[dict] = []
    tsym = str(trade.get("tradingsymbol") or "")
    entry_ts = int(_f(trade.get("entry_ts_ms")) or 0)
    exit_ts = int(_f(trade.get("exit_ts_ms")) or 0)
    inside = [s for s in snapshots if str(s.get("phase") or "") != "POST_EXIT"]
    if exit_ts and entry_ts and exit_ts < entry_ts:
        out.append(issue("NON_MONOTONIC_TS", f"exit {exit_ts} before entry {entry_ts}", exit_ts))
    if not inside:
        out.append(issue("NO_SNAPSHOTS", "no in-trade market snapshot recorded", entry_ts))
    else:
        first = int(inside[0]["ts_ms"])
        if first - entry_ts > gap_sec * 1000:
            out.append(issue("MISSING_ENTRY_SNAPSHOT", f"first snapshot {(first - entry_ts) / 1000:.1f}s after entry", first))
        prev = None
        for s in snapshots:
            ts = int(s["ts_ms"])
            if prev is not None and ts < prev:
                out.append(issue("NON_MONOTONIC_TS", f"snapshot {ts} after {prev}", ts))
            if prev is not None and ts - prev > gap_sec * 1000 and str(s.get("phase") or "") != "POST_EXIT":
                out.append(issue("SNAPSHOT_GAP", f"{(ts - prev) / 1000:.1f}s without a snapshot", prev))
            prev = ts
        stale = sum(1 for s in snapshots if int(_f(s.get("stale")) or 0))
        if stale:
            out.append(issue("STALE_QUOTES", f"{stale} of {len(snapshots)} snapshots had a stale quote"))
        nobid = sum(1 for s in snapshots if _f(s.get("bid")) is None)
        if nobid:
            out.append(issue("MISSING_BID", f"{nobid} snapshots without a bid"))
        entry_px = _f(trade.get("entry_premium"))
        b, a = _f(inside[0].get("bid")), _f(inside[0].get("ask"))
        if entry_px and b and a and abs(int(inside[0]["ts_ms"]) - entry_ts) <= gap_sec * 1000:
            if entry_px < b * (1 - book_tol_pct / 100.0) or entry_px > a * (1 + book_tol_pct / 100.0):
                out.append(issue("ENTRY_OUTSIDE_BOOK", f"entry {entry_px} vs book {b}/{a}", entry_ts))
    wrong = {str(s.get("tradingsymbol")) for s in list(snapshots) + list(events)
             if s.get("tradingsymbol") and str(s.get("tradingsymbol")) != tsym}
    if tsym and wrong:
        out.append(issue("CONTRACT_MISMATCH", f"records for {sorted(wrong)} under {tsym}"))
    fill_ids = [str(e.get("ref_id")) for e in events if e.get("event_type") == "FILL" and e.get("ref_id")]
    dups = [k for k, c in Counter(fill_ids).items() if c > 1]
    if dups:
        out.append(issue("DUPLICATE_FILL", f"fill ids recorded more than once: {dups}"))
    q_in, q_out = _f(trade.get("qty")), _f(trade.get("exit_qty"))
    if q_in and q_out is not None and abs(q_in - q_out) > 1e-6:
        out.append(issue("EXIT_QTY_MISMATCH", f"entered {q_in} exited {q_out}"))
    return out


def usable_for_learning(issues: Sequence[dict]) -> bool:
    return not any(i["severity"] == ERROR for i in issues)
