"""
Fresh funds + margin re-check right before every order / slice (spec §18.9, §18.12:
"Broker funds are rechecked immediately before execution").

ICARE sized the trade on the account snapshot it saw; by the time the executor sends
slice N, other trades may have filled and the broker may have blocked margin. So the
runner rebuilds the funds figure on every step and the engine re-checks it before
EACH PLACE:

  available = broker available margin (md:account:latest)
            - margin still promised to OTHER trades being executed (unfilled qty x cap)
            - fills the snapshot cannot yet reflect (unreflected_fill_value)
  slice     = min(slice, floor(available / (price x lot x (1 + buffer))))
  0 lots    -> INSUFFICIENT_FUNDS: no order (wait; the command times out if it persists)
  live mode with a stale / errored / paper-fallback snapshot -> FUNDS_STALE: no order
  until the broker figure is verified again.

No I/O here.
"""

from __future__ import annotations

import math
from typing import Iterable, Optional, Sequence, Tuple

FUNDS_STALE = "FUNDS_STALE"
INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS"


def funds_snapshot_stale(account: Optional[dict], now_ms: int, max_age_ms: int, live: bool) -> bool:
    """
    True when the snapshot cannot be trusted for a LIVE order: missing, too old, carrying an
    error, or the paper-ledger fallback run_account writes when getRMS fails. Paper / shadow
    trade against the paper ledger, so only age / presence matter there.
    """
    if not isinstance(account, dict) or not account:
        return True
    try:
        ts = int(float(account.get("ts_ms") or 0))
    except (TypeError, ValueError):
        ts = 0
    if ts <= 0 or (max_age_ms > 0 and now_ms - ts > max_age_ms):
        return True
    if live and (account.get("error") or str(account.get("source") or "") == "paper_ledger"):
        return True
    return False


def unreflected_fill_value(fills: Iterable[Sequence], account_ts_ms: int, live: bool) -> float:
    """
    Rs value of in-flight fills ([price, units, ts_ms, ...]) the funds snapshot does not show yet.
    Live: the broker's figure includes fills up to its own timestamp. Paper / shadow: the ledger
    only knows journal positions, i.e. none of the fills of trades still executing.
    """
    total = 0.0
    for f in fills:
        try:
            px, units, ts = float(f[0]), float(f[1]), int(f[2])
        except (TypeError, ValueError, IndexError):
            continue
        if live and ts <= account_ts_ms:
            continue
        total += px * units
    return round(total, 2)


def presend_lots(
    size: int, price: float, lot: float, available: Optional[float], stale: bool, buffer_pct: float,
) -> Tuple[int, str]:
    """(lots allowed for this slice, reason). reason "" = unchanged, FUNDS_REDUCED = cut by funds."""
    if stale:
        return 0, FUNDS_STALE
    if available is None or size <= 0:
        return size, ""
    per = price * lot * (1.0 + max(buffer_pct, 0.0) / 100.0)
    if per <= 0:
        return size, ""
    n = int(math.floor(max(available, 0.0) / per + 1e-9))
    if n < 1:
        return 0, INSUFFICIENT_FUNDS
    return (n, "FUNDS_REDUCED") if n < size else (size, "")
