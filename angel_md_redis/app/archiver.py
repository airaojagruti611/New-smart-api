import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except Exception as e:
    raise RuntimeError(
        "pyarrow is required for Parquet archiving. Install: pip install pyarrow pandas"
    ) from e

from .stream_archiver import StreamArchiver


class StreamParquetArchiver(StreamArchiver):
    """
    Redis Streams -> Parquet "data lake" writer.

    Reads from a stream using a consumer group, batches messages,
    writes Parquet files to disk, then XACKs those message IDs.

    Output partitioning:
      data_lake/
        stream=md_ticks_opt/
          dt=YYYY-MM-DD/
            underlying=IOC/   (or symbol=...)
              part-<ts>-<n>.parquet
    """

    LOG_TAG = "ARCHIVER"
    FILE_EXT = ".parquet"

    def __init__(
        self,
        stream: str,
        group: str,
        consumer: str,
        out_dir: str = "data_lake",
        batch_size: int = 8000,
        flush_sec: int = 10,
        block_ms: int = 2000,
        read_count: int = 1000,
        partition_by_symbol: bool = True,
        compression: str = "zstd",
        delete_after_ack: bool = False,
    ):
        self.compression = compression
        super().__init__(
            stream, group, consumer, out_dir=out_dir, batch_size=batch_size, flush_sec=flush_sec,
            block_ms=block_ms, read_count=read_count, partition_by_symbol=partition_by_symbol,
            delete_after_ack=delete_after_ack,
        )

    # ---------------------------
    # Parquet writing
    # ---------------------------

    def _append_parquet(self, folder: Path, df: pd.DataFrame) -> None:
        tmp_path, final_path = self._part_paths(folder)
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, tmp_path, compression=self.compression)
        tmp_path.replace(final_path)

    def _write_batch(self, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return

        df = pd.DataFrame(rows)

        # Ensure ts_recv exists and is numeric. When the producer did not set it,
        # fall back to the message's source time (stream-id ms), not archive
        # time, so a replay after midnight still lands in the right dt= folder.
        now_ms = int(time.time() * 1000)
        if "_redis_id" in df.columns:
            src_ms = pd.to_numeric(
                df["_redis_id"].astype(str).str.split("-", n=1).str[0], errors="coerce"
            )
        else:
            src_ms = pd.Series(now_ms, index=df.index)
        if "ts_recv" not in df.columns:
            df["ts_recv"] = src_ms
        df["ts_recv"] = (
            pd.to_numeric(df["ts_recv"], errors="coerce").fillna(src_ms).fillna(now_ms).astype("int64")
        )

        # Optional: partition by underlying/symbol
        key_col: Optional[str] = None
        if self.partition_by_symbol:
            for cand in ("underlying", "symbol"):
                if cand in df.columns:
                    key_col = cand
                    break

        # IMPORTANT: compute dt per row (so batches that span midnight land in the right folder)
        ts = pd.to_datetime(df["ts_recv"], unit="ms", utc=True)
        if self.partition_tz != "UTC":
            ts = ts.dt.tz_convert(self.partition_tz)
        df["_dt"] = ts.dt.strftime("%Y-%m-%d")

        for dt_str, part_dt in df.groupby("_dt", sort=True):
            part_dt = part_dt.drop(columns=["_dt"], errors="ignore")
            base = self.out_dir / self._stream_folder / f"dt={dt_str}"

            if key_col:
                for key, part_sym in part_dt.groupby(key_col, sort=False):
                    sub = base / f"{key_col}={str(key)}"
                    self._append_parquet(sub, part_sym)
            else:
                self._append_parquet(base, part_dt)
