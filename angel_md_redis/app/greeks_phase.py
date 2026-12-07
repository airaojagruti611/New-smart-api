"""
app/greeks_phase.py
───────────────────────
Greeks Analyzer — Trend Phase Engine.

Classifies each option contract's market phase from its own Greeks
history (per-contract state, keyed by tradingsymbol) + the underlying's
price behavior:

  ACCUMULATION  -> NO_TRADE   (quiet positioning, low gamma, stable IV)
  MARKUP        -> BUY CALL / BUY PUT on first entry; HOLD while still
                   in trade (does not re-fire Enter every tick)
  DISTRIBUTION  -> EXIT       (only fires after a MARKUP was flagged —
                                exiting a phase that was never entered
                                isn't meaningful)
  else          -> HOLD / NEUTRAL

Greek sign convention: CE delta lives in [0,1], PE delta in [-1,0]. The
brief's "delta >= 0.5 AND delta <= 0.8" is CE-side notation; PE mirrors
on magnitude (|delta| in the same band) per "BUY PUT (bearish mirror
logic)". Exit "delta decreasing" is also evaluated on |delta| so puts
weaken correctly (-0.60 -> -0.50).

Missing broker Greeks must NOT be coerced to 0.0 — that falsely triggers
Accumulation. When required fields are absent the result is NO_DATA.

Thresholds the brief doesn't pin a number to (gamma low/rising, iv
stable/rising/dropping-sharply, theta "increasing rapidly", price "small"
movement, what counts as "previous resistance") are defaulted below and
are all overridable by the runner.

No I/O here — pure dataclasses + functions/classes. Redis wiring lives
in run_greeks_analyzer.py.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional, Sequence

from .logging_setup import setup_logger

log = setup_logger("greeks_phase")

# ── Thresholds (all overridable via constructor) ────────────────────────
GAMMA_LOW_THRESHOLD = 0.02        # gamma below this -> "low gamma" (accumulation)
GAMMA_RISING_PCT = 10.0           # gamma up >= this % vs previous reading -> "increasing"
GAMMA_FALLING_PCT = -20.0         # one-tick gamma collapse -> "falling" (was -10: a single noisy tick exited)
TREND_WINDOW = 8                  # compare latest vs oldest in this window (not only last tick)
# Time-based trend window (used when analyze() gets ts_ms). Measured on the
# 2026-12-04 archive: a 10% gamma jump essentially never happens for 0.5-0.8
# delta contracts (current rule -> 0 MARKUP in 1.19M rows). Over 15 minutes
# the top ~10% of moves are about +3.6% gamma / +4% IV, so 2.5% / 2% marks a
# real, uncommon rise (same thresholds as the Expected Move fix).
TREND_WINDOW_SEC = 900
GAMMA_WINDOW_UP_PCT = 2.5
IV_WINDOW_UP_PCT = 2.0
WINDOW_MIN_SAMPLES = 3            # need a few readings before a window rise counts
# Steady exit (ts_ms given): besides a one-tick collapse, exit when the Greek
# has slid this far below its best reading since the MARKUP entry — the same
# size as the entry rise, so one noisy tick can no longer close the phase.
GAMMA_EXIT_DROP_PCT = 2.5
IV_EXIT_DROP_PCT = 2.0
DELTA_EXIT_DROP_PCT = 5.0         # |delta| this far below its since-entry peak
DELTA_EXIT_TICK_PCT = 8.0         # or this much in one tick
SLIDE_CONFIRM_SEC = 60            # the slide must persist this long (one spike tick is not a trend)
MARKUP_MAX_SEC = 1800             # MARKUP not re-confirmed for 30 min -> expires (NEUTRAL)
DELTA_CONV_PCT = 2.0              # |delta| up this % over the window -> "steadily increasing"
DELTA_CONV_MIN_SAMPLES = 3        # don't fire Markup on the first 1-2 ticks

PRICE_CHANGE_SMALL_PCT = 0.15     # |recent underlying price change %| below this -> "low movement"

IV_STABLE_BAND_PCT = 3.0          # |iv change %| within this -> "stable"
IV_RISING_PCT = 5.0               # iv up >= this % vs previous reading -> "rising"
IV_DROP_SHARP_PCT = -12.0         # one-tick IV collapse -> "dropping sharply" (was -8)

THETA_SURGE_PCT = 15.0            # |theta| change >= this % vs previous reading -> "increasing rapidly"

DELTA_ENTRY_MIN = 0.5
DELTA_ENTRY_MAX = 0.8


def _pct_change(curr: Optional[float], prev: Optional[float]) -> Optional[float]:
    if curr is None or prev is None or prev == 0:
        return None
    return round((curr - prev) / abs(prev) * 100.0, 4)


def _window_up(values: Sequence[float], rising_pct: float) -> bool:
    """True when the last sample is `rising_pct`% above the first sample in the window."""
    if len(values) < 2:
        return False
    first, last = float(values[0]), float(values[-1])
    if first == 0:
        return last > 0
    return ((last - first) / abs(first)) * 100.0 >= rising_pct


@dataclass(frozen=True)
class PhaseResult:
    phase: str            # "ACCUMULATION" / "MARKUP" / "DISTRIBUTION" / "NEUTRAL" / "NO_DATA"
    action: str            # "NO_TRADE" / "BUY CALL" / "BUY PUT" / "EXIT" / "HOLD"
    side: str               # "CE" / "PE" / ""
    delta: Optional[float]
    gamma: Optional[float]
    theta: Optional[float]
    vega: Optional[float]
    iv: Optional[float]
    delta_pct: Optional[float]
    gamma_pct: Optional[float]
    iv_pct: Optional[float]
    theta_pct: Optional[float]
    price_change_pct: Optional[float]
    breakout: Optional[bool]
    reason: str
    gamma_window_pct: Optional[float] = None
    iv_window_pct: Optional[float] = None


class GreeksPhaseTracker:
    """Per-contract (tradingsymbol) stateful phase tracker."""

    def __init__(
        self,
        gamma_low: float = GAMMA_LOW_THRESHOLD,
        gamma_rising_pct: float = GAMMA_RISING_PCT,
        gamma_falling_pct: float = GAMMA_FALLING_PCT,
        price_small_pct: float = PRICE_CHANGE_SMALL_PCT,
        iv_stable_band: float = IV_STABLE_BAND_PCT,
        iv_rising_pct: float = IV_RISING_PCT,
        iv_drop_sharp_pct: float = IV_DROP_SHARP_PCT,
        theta_surge_pct: float = THETA_SURGE_PCT,
        delta_entry_min: float = DELTA_ENTRY_MIN,
        delta_entry_max: float = DELTA_ENTRY_MAX,
        window_sec: float = TREND_WINDOW_SEC,
        gamma_window_up_pct: float = GAMMA_WINDOW_UP_PCT,
        iv_window_up_pct: float = IV_WINDOW_UP_PCT,
    ):
        self.gamma_low = gamma_low
        self.gamma_rising_pct = gamma_rising_pct
        self.gamma_falling_pct = gamma_falling_pct
        self.price_small_pct = price_small_pct
        self.iv_stable_band = iv_stable_band
        self.iv_rising_pct = iv_rising_pct
        self.iv_drop_sharp_pct = iv_drop_sharp_pct
        self.theta_surge_pct = theta_surge_pct
        self.delta_entry_min = delta_entry_min
        self.delta_entry_max = delta_entry_max
        self.window_sec = window_sec
        self.gamma_window_up_pct = gamma_window_up_pct
        self.iv_window_up_pct = iv_window_up_pct
        # (ts_ms, gamma, iv) readings inside the time window
        self._timed_hist: Deque[tuple] = deque()
        self._markup_ts: Optional[float] = None          # last MARKUP confirmation time
        self._markup_peak: Optional[tuple] = None        # (gamma, iv, |delta|) best since entry
        self._slide_since: dict = {}                     # greek -> ts the slide was first seen

        self._prev_delta: Optional[float] = None
        self._prev_gamma: Optional[float] = None
        self._prev_iv: Optional[float] = None
        self._prev_theta: Optional[float] = None
        self._in_markup: bool = False  # gates DISTRIBUTION to only fire post-entry
        self._gamma_hist: Deque[float] = deque(maxlen=TREND_WINDOW)
        self._iv_hist: Deque[float] = deque(maxlen=TREND_WINDOW)
        self._abs_delta_hist: Deque[float] = deque(maxlen=TREND_WINDOW)

    def _slide_held(self, name: str, sliding: bool, ts_ms: float) -> bool:
        """True once `sliding` has stayed true for SLIDE_CONFIRM_SEC; resets when it stops."""
        if not sliding:
            self._slide_since.pop(name, None)
            return False
        first = self._slide_since.setdefault(name, float(ts_ms))
        return float(ts_ms) - first >= SLIDE_CONFIRM_SEC * 1000.0

    def analyze(
        self,
        cp: str,
        delta: Optional[float],
        gamma: Optional[float],
        theta: Optional[float],
        vega: Optional[float],
        iv: Optional[float],
        price_change_pct: Optional[float],
        breakout: Optional[bool] = None,
        ts_ms: Optional[float] = None,
    ) -> PhaseResult:
        cp = (cp or "").strip().upper()
        side = "CE" if cp == "CE" else ("PE" if cp == "PE" else "")

        # Required for any real phase decision. Do not coerce to 0.0 —
        # missing broker Greeks previously looked like Accumulation.
        if delta is None or gamma is None or iv is None:
            missing = []
            if delta is None:
                missing.append("delta")
            if gamma is None:
                missing.append("gamma")
            if iv is None:
                missing.append("iv")
            result = PhaseResult(
                phase="NO_DATA", action="HOLD", side=side,
                delta=delta, gamma=gamma, theta=theta, vega=vega, iv=iv,
                delta_pct=None, gamma_pct=None, iv_pct=None, theta_pct=None,
                price_change_pct=price_change_pct, breakout=breakout,
                reason=f"missing_greeks:{'+'.join(missing)}",
            )
            log.debug("LOGIC_OUT %s", result)
            return result

        delta_pct = _pct_change(delta, self._prev_delta)
        gamma_pct = _pct_change(gamma, self._prev_gamma)
        iv_pct = _pct_change(iv, self._prev_iv)
        theta_pct = _pct_change(theta, self._prev_theta)

        abs_delta = abs(delta)
        prev_abs_delta = abs(self._prev_delta) if self._prev_delta is not None else None
        abs_delta_pct = _pct_change(abs_delta, prev_abs_delta)

        gamma_hist = list(self._gamma_hist) + [gamma]
        iv_hist = list(self._iv_hist) + [iv]
        abs_delta_hist = list(self._abs_delta_hist) + [abs_delta]

        gamma_window_pct: Optional[float] = None
        iv_window_pct: Optional[float] = None
        if ts_ms is not None:
            # Time window: compare against the oldest reading still inside it.
            cutoff = float(ts_ms) - self.window_sec * 1000.0
            while self._timed_hist and self._timed_hist[0][0] < cutoff:
                self._timed_hist.popleft()
            self._timed_hist.append((float(ts_ms), gamma, iv))
            if len(self._timed_hist) >= WINDOW_MIN_SAMPLES:
                _, g0, i0 = self._timed_hist[0]
                gamma_window_pct = _pct_change(gamma, g0)
                iv_window_pct = _pct_change(iv, i0)
            gamma_win_up = gamma_window_pct is not None and gamma_window_pct >= self.gamma_window_up_pct
            iv_win_up = iv_window_pct is not None and iv_window_pct >= self.iv_window_up_pct
        else:
            # No timestamps (old callers/tests): last-8-samples window.
            gamma_win_up = _window_up(gamma_hist, self.gamma_rising_pct)
            iv_win_up = _window_up(iv_hist, self.iv_rising_pct)

        gamma_rising = (gamma_pct is not None and gamma_pct >= self.gamma_rising_pct) or gamma_win_up
        gamma_falling = gamma_pct is not None and gamma_pct <= self.gamma_falling_pct
        iv_rising = (iv_pct is not None and iv_pct >= self.iv_rising_pct) or iv_win_up
        # IV "stable" requires a prior reading; first tick must not count as stable.
        iv_stable = iv_pct is not None and abs(iv_pct) <= self.iv_stable_band
        iv_dropping_sharply = iv_pct is not None and iv_pct <= self.iv_drop_sharp_pct
        # Magnitude: CE and PE both "weaken" when |delta| falls.
        delta_decreasing = abs_delta_pct is not None and abs_delta_pct < 0
        if ts_ms is not None:
            # Steady version: a big one-tick drop OR a slide from the since-entry best.
            delta_decreasing = abs_delta_pct is not None and abs_delta_pct <= -DELTA_EXIT_TICK_PCT
            if self._in_markup and self._markup_peak is not None:
                pg, pi, pd_ = self._markup_peak
                pg, pi, pd_ = max(pg, gamma), max(pi, iv), max(pd_, abs_delta)
                self._markup_peak = (pg, pi, pd_)
                g_slide, i_slide, d_slide = _pct_change(gamma, pg), _pct_change(iv, pi), _pct_change(abs_delta, pd_)
                gamma_falling = gamma_falling or self._slide_held(
                    "gamma", g_slide is not None and g_slide <= -GAMMA_EXIT_DROP_PCT, ts_ms)
                iv_dropping_sharply = iv_dropping_sharply or self._slide_held(
                    "iv", i_slide is not None and i_slide <= -IV_EXIT_DROP_PCT, ts_ms)
                delta_decreasing = delta_decreasing or self._slide_held(
                    "delta", d_slide is not None and d_slide <= -DELTA_EXIT_DROP_PCT, ts_ms)
        delta_rising = (
            (abs_delta_pct is not None and abs_delta_pct > 0)
            or _window_up(abs_delta_hist, DELTA_CONV_PCT)
        )
        theta_surging = theta_pct is not None and abs(theta_pct) >= self.theta_surge_pct
        price_small = price_change_pct is not None and abs(price_change_pct) < self.price_small_pct
        # Spec §7.4 "price > previous resistance" is a REQUIRED Markup leg.
        # breakout=None (pivots/spot unavailable) is "not evaluated" and must
        # NOT be treated as a breakout -> no entry, reason says so.
        breakout_ok = breakout is True
        in_delta_band = self.delta_entry_min <= abs_delta <= self.delta_entry_max

        reasons = []

        entry_conditions = in_delta_band and gamma_rising and iv_rising and breakout_ok
        markup_expired = (
            self._in_markup and ts_ms is not None and self._markup_ts is not None
            and float(ts_ms) - self._markup_ts > MARKUP_MAX_SEC * 1000.0
        )
        if self._in_markup and entry_conditions and ts_ms is not None:
            self._markup_ts = float(ts_ms)          # re-confirmed: keep the phase fresh
            markup_expired = False

        if markup_expired:
            phase, action = "NEUTRAL", "HOLD"
            self._in_markup = False
            self._markup_peak = None
            reasons.append("markup_expired_not_reconfirmed")

        elif self._in_markup:
            # Already in a trade: only look for the exit trigger. Staying
            # in MARKUP re-emits HOLD, not another entry signal.
            exit_now = delta_decreasing or gamma_falling or iv_dropping_sharply or theta_surging
            if exit_now:
                phase, action = "DISTRIBUTION", "EXIT"
                self._in_markup = False
                self._markup_peak = None
                if delta_decreasing:
                    reasons.append("delta_decreasing")
                if gamma_falling:
                    reasons.append("gamma_falling")
                if iv_dropping_sharply:
                    reasons.append("iv_dropping_sharply")
                if theta_surging:
                    reasons.append("theta_increasing_rapidly")
            else:
                phase, action = "MARKUP", "HOLD"
                reasons.append("in_trade_no_exit_trigger")

        elif in_delta_band and gamma_rising and iv_rising and breakout_ok:
            # Spec §7.4 Markup: 0.5<=|delta|<=0.8 AND gamma increasing AND
            # iv rising AND price beyond previous resistance (CE: > R1,
            # PE: < S1). All four legs required; no delta-only shortcut.
            phase = "MARKUP"
            action = "BUY CALL" if cp == "CE" else ("BUY PUT" if cp == "PE" else "HOLD")
            self._in_markup = True
            if ts_ms is not None:
                self._markup_ts = float(ts_ms)
                self._markup_peak = (gamma, iv, abs_delta)
                self._slide_since = {}
            reasons.append("delta_in_range+gamma_rising+iv_rising+breakout")
            if delta_rising:
                reasons.append("delta_rising")

        elif in_delta_band and gamma_rising and iv_rising and breakout is None:
            # Every Greek leg met but the price leg could not be evaluated.
            phase, action = "NEUTRAL", "HOLD"
            reasons.append("markup_greeks_met+breakout_unavailable")

        elif (
            gamma <= self.gamma_low
            and price_small
            and iv_stable
            and abs_delta < self.delta_entry_min
        ):
            # Accumulation is quiet near-ATM positioning (spec example delta ~0.40–0.50).
            # Do NOT dump ATM 0.5–0.8 or deep-ITM delta=1.0 into NO_TRADE just because
            # NSE stock-option gamma is typically < 0.02.
            phase = "ACCUMULATION"
            action = "NO_TRADE"
            reasons.append("low_gamma+low_price_move+iv_stable")

        else:
            phase, action = "NEUTRAL", "HOLD"
            reasons.append("no_phase_match")

        self._prev_delta, self._prev_gamma = delta, gamma
        self._prev_iv, self._prev_theta = iv, theta
        self._gamma_hist.append(gamma)
        self._iv_hist.append(iv)
        self._abs_delta_hist.append(abs_delta)

        result = PhaseResult(
            phase=phase, action=action, side=side,
            delta=delta, gamma=gamma, theta=theta, vega=vega, iv=iv,
            delta_pct=abs_delta_pct if abs_delta_pct is not None else delta_pct,
            gamma_pct=gamma_pct, iv_pct=iv_pct, theta_pct=theta_pct,
            price_change_pct=price_change_pct, breakout=breakout,
            reason="|".join(reasons),
            gamma_window_pct=gamma_window_pct, iv_window_pct=iv_window_pct,
        )
        log.debug("LOGIC_OUT %s", result)
        return result
