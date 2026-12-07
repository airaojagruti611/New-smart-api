"""
Parquet candle store for the lab.

  data/candles/tf=1m/symbol=SBIN/2025-03.parquet   (one file per month)
  data/candles/tf=1d/symbol=SBIN/all.parquet
  data/manifest/tf=1m/SBIN.json                     (what was fetched, for resume)

Columns: ts_ms (bar END, epoch ms, same convention as live), o, h, l, c, v
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Iterable, List

import pandas as pd

from .live_code import DATA_DIR

COLS = ["ts_ms", "o", "h", "l", "c", "v"]


def candle_dir(tf: str, symbol: str) -> Path:
    return DATA_DIR / "candles" / f"tf={tf}" / f"symbol={symbol.upper()}"


def write_frame(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df = df[COLS].drop_duplicates("ts_ms", keep="last").sort_values("ts_ms").reset_index(drop=True)
    tmp = path.with_suffix(".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(path)


def candles_to_frame(candles: Iterable) -> pd.DataFrame:
    rows = [(c.ts_ms, c.o, c.h, c.l, c.c, c.v) for c in candles]
    return pd.DataFrame(rows, columns=COLS)


def load(tf: str, symbol: str) -> pd.DataFrame:
    files = sorted(candle_dir(tf, symbol).glob("*.parquet"))
    if not files:
        return pd.DataFrame(columns=COLS)
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return df.drop_duplicates("ts_ms", keep="last").sort_values("ts_ms").reset_index(drop=True)


def symbols_with_data(tf: str) -> List[str]:
    root = DATA_DIR / "candles" / f"tf={tf}"
    if not root.exists():
        return []
    return sorted(p.name.split("=", 1)[1] for p in root.iterdir() if p.is_dir())


def _manifest_path(tf: str, symbol: str) -> Path:
    return DATA_DIR / "manifest" / f"tf={tf}" / f"{symbol.upper()}.json"


def read_manifest(tf: str, symbol: str) -> Dict[str, dict]:
    p = _manifest_path(tf, symbol)
    if not p.exists():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


def write_manifest(tf: str, symbol: str, data: Dict[str, dict]) -> None:
    p = _manifest_path(tf, symbol)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, indent=1, sort_keys=True), encoding="utf-8")
