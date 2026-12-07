"""
Copy 1m candles the live pipeline already archived (angel_md_redis/data_lake)
into the lab store, so studies can run before the Angel history download works.

Read-only on the live side. Existing lab bars for the same timestamps are kept
(Angel history wins over archived live bars).

  ./run.sh import_datalake.py
"""

from __future__ import annotations

import glob
from collections import defaultdict

import pandas as pd

from lab import live_code
from lab import store

from app.candle_builder import in_session
from app.history_bootstrap import IST

SRC = live_code.LIVE_DIR / "data_lake" / "stream=md_candles_1m"


def main() -> None:
    files = glob.glob(str(SRC / "**" / "*.parquet"), recursive=True)
    if not files:
        print(f"no archived 1m candles under {SRC}")
        return
    by_sym = defaultdict(list)
    for f in files:
        by_sym[f.split("symbol=")[1].split("/")[0]].append(f)

    for sym, fs in sorted(by_sym.items()):
        raw = pd.concat([pd.read_parquet(f, columns=store.COLS) for f in fs], ignore_index=True)
        df = raw.apply(pd.to_numeric, errors="coerce").dropna()
        df["ts_ms"] = df["ts_ms"].astype("int64")
        df = df[df["ts_ms"].map(in_session)]
        df = df.drop_duplicates("ts_ms", keep="last")
        df["month"] = pd.to_datetime(df["ts_ms"], unit="ms", utc=True).dt.tz_convert(IST).dt.strftime("%Y-%m")
        added = 0
        for month, part in df.groupby("month"):
            path = store.candle_dir("1m", sym) / f"{month}.parquet"
            part = part[store.COLS]
            if path.exists():
                have = pd.read_parquet(path)
                new = part[~part["ts_ms"].isin(have["ts_ms"])]
                added += len(new)
                part = pd.concat([have, new], ignore_index=True)
            else:
                added += len(part)
            store.write_frame(path, part)
        print(f"{sym}: +{added} bars")


if __name__ == "__main__":
    main()
