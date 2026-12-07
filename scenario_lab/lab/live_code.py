"""
Read-only bridge to the live pipeline's code in ../angel_md_redis/app.

The lab imports the SAME indicator / candle / Angel helpers as live so a
backtest and the live algo cannot compute Supertrend etc. differently.
Nothing here writes to Redis or touches the running pipeline.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

LAB_DIR = Path(__file__).resolve().parents[1]
LIVE_DIR = LAB_DIR.parent / "angel_md_redis"
DATA_DIR = Path(os.getenv("LAB_DATA_DIR") or LAB_DIR / "data")

# India time, defined here (same as app.history_bootstrap.IST) so the offline lab does not import
# that module, which needs redis: the client's laptop has only requirements-client.txt.
try:
    from zoneinfo import ZoneInfo
    IST = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - no tz database and no tzdata package
    import datetime as _dt
    IST = _dt.timezone(_dt.timedelta(hours=5, minutes=30))

if not (LIVE_DIR / "app").is_dir():
    raise RuntimeError(f"live code not found at {LIVE_DIR}/app")

# Angel's historical-candle API needs an API key from a "Historical" SmartAPI
# app; the trading key returns AG8004 "Invalid API Key". If ANGEL_HIST_API_KEY
# is set (env or the workspace .env), use it as ANGEL_API_KEY in THIS process
# only. The live pipeline is a separate process and keeps its own key.
def _hist_key() -> str:
    key = (os.getenv("ANGEL_HIST_API_KEY") or "").strip()
    if key:
        return key
    try:
        from dotenv import dotenv_values
    except ImportError:
        return ""
    for env_file in (LIVE_DIR / ".env", LIVE_DIR.parent / ".env", LAB_DIR / ".env"):
        if env_file.exists():
            key = (dotenv_values(env_file).get("ANGEL_HIST_API_KEY") or "").strip()
            if key:
                return key
    return ""


HIST_KEY_IN_USE = bool(_hist_key())
if HIST_KEY_IN_USE:
    os.environ["ANGEL_API_KEY"] = _hist_key()

# Keep the lab's ScripMaster copy separate from the live one.
os.environ.setdefault("SCRIPMASTER_PATH", str(DATA_DIR / "OpenAPIScripMaster.json"))

if str(LIVE_DIR) not in sys.path:
    sys.path.insert(0, str(LIVE_DIR))
