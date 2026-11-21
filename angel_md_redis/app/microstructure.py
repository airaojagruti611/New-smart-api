"""
Order-book primitives shared by the bid/ask, imbalance, order-flow,
smart-money and stock entry/exit detectors.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Optional


@dataclass(frozen=True)
class DepthLevel:
    price: float
    qty: float


@dataclass
class RollingStat:
    """Fixed-window rolling average (in-memory, per-symbol/contract); ignores non-positive values."""

    window: int
    _buf: Deque[float] = field(default_factory=deque, repr=False)

    def __post_init__(self) -> None:
        self._buf = deque(maxlen=max(1, self.window))

    def push(self, v: float) -> None:
        if v and v > 0:
            self._buf.append(v)

    @property
    def avg(self) -> Optional[float]:
        if not self._buf:
            return None
        return sum(self._buf) / len(self._buf)

    @property
    def n(self) -> int:
        return len(self._buf)


@dataclass(frozen=True)
class SpreadResult:
    raw_spread: float
    spread_pct: float
    mid: float


def compute_spread(bid: Optional[float], ask: Optional[float]) -> SpreadResult:
    """
    Raw spread = Ask - Bid; Spread% = Raw spread / Mid * 100.
    Invalid/crossed/missing quotes -> zeroed result (caller should treat as NO_DATA).
    """
    if bid is None or ask is None or bid <= 0 or ask <= 0 or ask < bid:
        return SpreadResult(raw_spread=0.0, spread_pct=0.0, mid=0.0)
    mid = (bid + ask) / 2.0
    raw = ask - bid
    pct = (raw / mid) * 100.0 if mid > 0 else 0.0
    return SpreadResult(raw_spread=round(raw, 4), spread_pct=round(pct, 4), mid=round(mid, 4))


def classify_trade(
    trade_price: Optional[float],
    prev_trade_price: Optional[float],
    bid: Optional[float],
    ask: Optional[float],
) -> str:
    """
    Buy pressure  = trades that hit the ask (aggressive buyer lifting offers)
    Sell pressure = trades that hit the bid (aggressive seller hitting bids)
    Falls back to the tick rule (price vs previous print) when the trade
    prints inside the spread and can't be quote-classified.
    """
    if trade_price is None or trade_price <= 0:
        return "NONE"
    if ask and trade_price >= ask:
        return "BUY"
    if bid and trade_price <= bid:
        return "SELL"
    if prev_trade_price is not None:
        if trade_price > prev_trade_price:
            return "BUY"
        if trade_price < prev_trade_price:
            return "SELL"
    return "NONE"
