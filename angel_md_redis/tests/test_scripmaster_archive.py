"""ScripMaster daily archive (run_fo_universe) and SCRIPMASTER_NO_REFRESH (app.scripmaster) — used by backtest replay."""

import datetime as dt
import gzip
import json

import pytest

import run_fo_universe as FU
from app import scripmaster as SM


def test_archive_once_per_day(tmp_path):
    src = tmp_path / "OpenAPIScripMaster.json"
    src.write_text(json.dumps([{"symbol": "A"}]))
    out = tmp_path / "arch"
    p = FU.archive_scripmaster(dt.date(2026, 12, 4), src, out)
    assert p.name == "OpenAPIScripMaster-2026-12-04.json.gz"
    with gzip.open(p, "rt") as f:
        assert json.load(f) == [{"symbol": "A"}]
    src.write_text(json.dumps([{"symbol": "B"}]))
    assert FU.archive_scripmaster(dt.date(2026, 12, 4), src, out) == p     # not overwritten
    with gzip.open(p, "rt") as f:
        assert json.load(f) == [{"symbol": "A"}]
    assert FU.archive_scripmaster(dt.date(2026, 12, 5), tmp_path / "missing.json", out) is None


def test_no_refresh_never_downloads(tmp_path, monkeypatch):
    monkeypatch.setenv("SCRIPMASTER_NO_REFRESH", "1")
    monkeypatch.setattr(SM.requests, "get", lambda *a, **k: pytest.fail("downloaded"))
    with pytest.raises(FileNotFoundError):
        SM.load_scripmaster(tmp_path / "none.json")
    old = tmp_path / "old.json"
    old.write_text(json.dumps([{"token": "1", "symbol": "TCS-EQ", "name": "TCS", "expiry": "", "strike": "-1",
                                "lotsize": "1", "instrumenttype": "", "exch_seg": "NSE", "tick_size": "5"}]))
    import os
    os.utime(old, (0, 0))                                                    # very stale: still used
    assert "TCS-EQ" in set(SM.load_scripmaster(old)["symbol"])
