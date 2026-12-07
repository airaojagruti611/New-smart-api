"""
run_alert_notify.py
───────────────────
Pushes circuit-breaker alerts (md:alerts, written by run_circuit_breaker.py)
to a person instead of leaving them only in the logs.

Reads    md:alerts  (from the newest entry at start: old alerts are not replayed)
Sends    desktop notification (notify-send) when available, and Telegram when
         ALERT_TELEGRAM_BOT_TOKEN and ALERT_TELEGRAM_CHAT_ID are set.

Only levels in ALERT_NOTIFY_LEVELS (default CRITICAL,URGENT) are sent.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import time

import redis
import requests

from app.config import REDIS_URL

STREAM = os.getenv("STREAM_ALERTS", "md:alerts")
LEVELS = {s.strip().upper() for s in os.getenv("ALERT_NOTIFY_LEVELS", "CRITICAL,URGENT").split(",") if s.strip()}
TG_TOKEN = os.getenv("ALERT_TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.getenv("ALERT_TELEGRAM_CHAT_ID", "")
NOTIFY_SEND = shutil.which("notify-send")


def _text(f: dict) -> str:
    parts = [f.get("level") or f.get("severity") or "", f.get("code") or f.get("event") or "",
             f"state={f.get('state', '')}", f.get("message") or ""]
    return " ".join(p for p in parts if p).strip()


def send(f: dict) -> None:
    msg = _text(f)
    print(f"[ALERT] {msg}", flush=True)
    if NOTIFY_SEND:
        try:
            subprocess.run([NOTIFY_SEND, "-u", "critical", "Trading circuit breaker", msg], timeout=5, check=False)
        except Exception as e:
            print(f"[ALERT] notify-send failed: {e!r}", flush=True)
    if TG_TOKEN and TG_CHAT:
        try:
            requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                          data={"chat_id": TG_CHAT, "text": f"Circuit breaker: {msg}"}, timeout=10)
        except Exception as e:
            print(f"[ALERT] telegram failed: {e!r}", flush=True)


def main() -> int:
    print(f"[ALERT] watching {STREAM} levels={sorted(LEVELS)} desktop={bool(NOTIFY_SEND)} "
          f"telegram={bool(TG_TOKEN and TG_CHAT)}", flush=True)
    last_id = "$"
    while True:
        try:
            r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
            while True:
                resp = r.xread({STREAM: last_id}, count=100, block=5000) or []
                for _stream, msgs in resp:
                    for msg_id, f in msgs:
                        last_id = msg_id
                        lvl = str(f.get("level") or f.get("severity") or "").upper()
                        if not LEVELS or lvl in LEVELS:
                            send(f)
        except KeyboardInterrupt:
            return 0
        except Exception as e:
            print(f"[ALERT] redis error {e!r}; retry in 5s", flush=True)
            time.sleep(5)


if __name__ == "__main__":
    raise SystemExit(main())
