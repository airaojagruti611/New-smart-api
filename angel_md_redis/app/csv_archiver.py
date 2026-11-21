import csv
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .stream_archiver import StreamArchiver, ZoneInfo


class StreamCsvArchiver(StreamArchiver):
    """
    Redis Streams -> CSV "data lake" writer.

    Reads from a stream using a consumer group, buffers messages,
    writes CSV part files to disk, then XACKs those message IDs.

    Output partitioning:
      data_lake/
        stream=md_regime/
          dt=YYYY-MM-DD/
            part-<ts>.csv
        stream=md_volume_signal/
          dt=YYYY-MM-DD/
            symbol=NIFTY/
              part-<ts>.csv
    """

    LOG_TAG = "CSV_ARCHIVER"
    FILE_EXT = ".csv"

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
        partition_by_symbol: bool = False,
        delete_after_ack: bool = False,
    ):
        super().__init__(
            stream, group, consumer, out_dir=out_dir, batch_size=batch_size, flush_sec=flush_sec,
            block_ms=block_ms, read_count=read_count, partition_by_symbol=partition_by_symbol,
            delete_after_ack=delete_after_ack,
        )

    def _prepare_row(self, row: Dict[str, Any], mid: str) -> None:
        # prefer producer timestamp (ts_ms, then ts_recv); else the message's
        # source time (stream-id ms); archive time only as a last resort
        fallback_ms = self._id_ms(mid) or int(time.time() * 1000)
        ts_val = row.get("ts_ms") or row.get("ts_recv")
        try:
            row["ts_recv"] = int(float(ts_val)) if ts_val not in (None, "") else fallback_ms
        except Exception:
            row["ts_recv"] = fallback_ms

    # ---------------------------
    # CSV writing
    # ---------------------------

    def _to_dt(self, ts_ms: int) -> str:
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        if self.partition_tz != "UTC":
            dt = dt.astimezone(ZoneInfo(self.partition_tz))  # type: ignore[misc]
        return dt.strftime("%Y-%m-%d")

    def _append_csv_part(self, folder: Path, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return

        # Stable column order: metadata first, then sorted remaining keys
        meta_cols = ["ts_recv", "ts_ms", "_redis_id", "_stream"]
        keys = set()
        for r in rows:
            keys.update(r.keys())
        other_cols = sorted(k for k in keys if k not in meta_cols)
        fieldnames = [c for c in meta_cols if c in keys] + other_cols

        tmp_path, final_path = self._part_paths(folder)

        with tmp_path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
            w.writeheader()
            for r in rows:
                w.writerow({k: ("" if v is None else v) for k, v in r.items()})

        tmp_path.replace(final_path)

    def _write_batch(self, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return

        # Optional: partition by underlying/symbol (volume signals benefit from this)
        key_col: Optional[str] = None
        if self.partition_by_symbol:
            for cand in ("underlying", "symbol"):
                if any((cand in r) for r in rows):
                    key_col = cand
                    break

        # Compute dt per row so cross-midnight batches land correctly
        by_dt: Dict[str, List[Dict[str, Any]]] = {}
        for r in rows:
            ts_recv = int(r.get("ts_recv") or int(time.time() * 1000))
            dt_str = self._to_dt(ts_recv)
            by_dt.setdefault(dt_str, []).append(r)

        for dt_str, part_dt in sorted(by_dt.items()):
            base = self.out_dir / self._stream_folder / f"dt={dt_str}"

            if key_col:
                by_key: Dict[str, List[Dict[str, Any]]] = {}
                for r in part_dt:
                    key = str(r.get(key_col) or "UNKNOWN")
                    by_key.setdefault(key, []).append(r)
                for key, part_sym in by_key.items():
                    sub = base / f"{key_col}={key}"
                    self._append_csv_part(sub, part_sym)
            else:
                self._append_csv_part(base, part_dt)
