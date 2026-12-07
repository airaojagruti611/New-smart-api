"""
Download the Fyers parquet dataset from Google Drive (AI plan Phase 1, step 1.1).

Needs rclone with a Google Drive remote that can see the shared "fyers" folder.
One-time setup (interactive, done by the user):
    ./run.sh download_fyers.py --install      # rclone binary -> ~/.local/bin (no sudo)
    ~/.local/bin/rclone config                # n) new remote, name: gdrive, storage: drive,
                                              #    scope 2 (read-only), browser login
Then:
    ./run.sh download_fyers.py --dry-run                      # what would be copied
    ./run.sh download_fyers.py --kinds eq_1d,opt_1m --symbols HDFCBANK,INFY
    ./run.sh download_fyers.py                                # everything (~11 GB)

Resumable: rclone skips files already present with the same size. Bandwidth is capped
(--bwlimit, default 8M) so a run during market hours does not starve the live websocket;
heavy runs are still best after 15:30 IST.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

from lab import fyers

FOLDER_ID = "1Q6tbpxilFFTvX07ZnifZpGNhzQUDuS2E"     # Drive folder "fyers" (shared, read-only)
KINDS = ("eq_1d", "eq_1m", "fut_1m", "opt_1m")
LOCAL_BIN = Path.home() / ".local" / "bin"


def rclone_bin() -> str:
    for cand in (shutil.which("rclone"), str(LOCAL_BIN / "rclone")):
        if cand and os.access(cand, os.X_OK):
            return cand
    return ""


def install() -> int:
    """Official static build into ~/.local/bin (user space, no sudo)."""
    import platform
    import tempfile
    import zipfile
    import urllib.request

    arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(), "")
    if not arch:
        print(f"unsupported arch {platform.machine()}")
        return 1
    url = f"https://downloads.rclone.org/rclone-current-linux-{arch}.zip"
    with tempfile.TemporaryDirectory() as tmp:
        z = Path(tmp) / "rclone.zip"
        print(f"downloading {url}")
        # downloads.rclone.org answers 403 to the default "Python-urllib" agent
        req = urllib.request.Request(url, headers={"User-Agent": "curl/8"})
        with urllib.request.urlopen(req, timeout=120) as resp, open(z, "wb") as fh:
            shutil.copyfileobj(resp, fh)
        with zipfile.ZipFile(z) as zf:
            member = next(n for n in zf.namelist() if n.endswith("/rclone"))
            LOCAL_BIN.mkdir(parents=True, exist_ok=True)
            target = LOCAL_BIN / "rclone"
            with zf.open(member) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst)
            target.chmod(0o755)
    print(f"installed {target}; next: {target} config  (remote name 'gdrive', type drive, read-only scope)")
    return 0


def build_cmd(rc: str, remote: str, kinds, symbols, bwlimit: str, dry_run: bool) -> list:
    cmd = [rc, "copy", f"{remote}:", str(fyers.RAW_DIR), "--drive-root-folder-id", FOLDER_ID,
           "--transfers", "4", "--checkers", "8", "--bwlimit", bwlimit, "--stats", "30s",
           "--stats-one-line", "--fast-list"]
    for k in kinds:
        if symbols:
            for s in symbols:
                cmd += ["--include", f"/{k}/{s}.parquet" if k == "eq_1d" else f"/{k}/*/{s}.parquet"]
        else:
            cmd += ["--include", f"/{k}/**"]
    if dry_run:
        cmd.append("--dry-run")
    return cmd


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--install", action="store_true", help="install rclone into ~/.local/bin")
    ap.add_argument("--remote", default="gdrive")
    ap.add_argument("--kinds", default=",".join(KINDS))
    ap.add_argument("--symbols", help="comma-separated subset")
    ap.add_argument("--bwlimit", default="8M")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    if a.install:
        return install()
    rc = rclone_bin()
    if not rc:
        print("rclone not found: run ./run.sh download_fyers.py --install, then rclone config")
        return 2
    kinds = [k.strip() for k in a.kinds.split(",") if k.strip() in KINDS]
    symbols = [s.strip().upper() for s in a.symbols.split(",")] if a.symbols else []
    fyers.RAW_DIR.mkdir(parents=True, exist_ok=True)
    cmd = build_cmd(rc, a.remote, kinds, symbols, a.bwlimit, a.dry_run)
    print(" ".join(cmd))
    return subprocess.call(cmd)


if __name__ == "__main__":
    sys.exit(main())
