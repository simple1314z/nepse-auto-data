"""Sync/backfill historical floorsheet CSVs from socrateai-official/nepse-open-data.

Uses parallel gzip-compressed downloads from raw.githubusercontent.com so only the
`floorsheet/` CSV files are fetched (skipping thousands of unrelated OHLC files).
"""

from __future__ import annotations

import gzip
import json
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
FLOORSHEET_DIR = ROOT_DIR / "floorsheet"
TREE_URL = "https://github.com/socrateai-official/nepse-open-data/tree/main/floorsheet"
RAW_BASE = "https://raw.githubusercontent.com/socrateai-official/nepse-open-data/main/floorsheet"
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"


def list_socrateai_floorsheet_files() -> list[str]:
    """Fetch the sorted list of floorsheet_*.csv filenames from the GitHub tree page."""
    req = urllib.request.Request(TREE_URL, headers={"User-Agent": USER_AGENT})
    html = urllib.request.urlopen(req, timeout=25).read().decode("utf-8", errors="ignore")
    m = re.search(
        r'<script type="application/json" data-target="react-app\.embeddedData">(.*?)</script>',
        html,
        re.S,
    )
    if not m:
        raise RuntimeError("Could not parse GitHub tree JSON from socrateai-official/nepse-open-data")
    data = json.loads(m.group(1))
    items = (
        data.get("payload", {}).get("codeViewTreeRoute", {}).get("tree", {}).get("items")
        or data.get("payload", {}).get("tree", {}).get("items")
        or []
    )
    return sorted(i["name"] for i in items if i.get("name", "").endswith(".csv"))


def download_one(filename: str, overwrite: bool = False) -> tuple[str, str, int]:
    """Download one floorsheet CSV with gzip compression and atomic write."""
    dest = FLOORSHEET_DIR / filename
    if dest.exists() and not overwrite and dest.stat().st_size > 200:
        return (filename, "skipped", dest.stat().st_size)

    url = f"{RAW_BASE}/{filename}"
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                    raw = gzip.decompress(raw)
            tmp = dest.with_suffix(".csv.tmp")
            tmp.write_bytes(raw)
            tmp.replace(dest)
            return (filename, "downloaded", len(raw))
        except Exception as exc:
            last_err = exc
            time.sleep(1.0 * (attempt + 1))
    return (filename, f"error:{last_err}", 0)


def sync_from_socrateai(overwrite: bool = False, max_workers: int = 16) -> tuple[int, int, int]:
    """Download all missing floorsheet CSVs concurrently."""
    FLOORSHEET_DIR.mkdir(parents=True, exist_ok=True)
    filenames = list_socrateai_floorsheet_files()
    downloaded = 0
    skipped = 0
    errors = 0
    total_bytes = 0

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(download_one, fn, overwrite) for fn in filenames]
        for idx, fut in enumerate(as_completed(futures), 1):
            fn, status, size = fut.result()
            if status == "downloaded":
                downloaded += 1
                total_bytes += size
            elif status == "skipped":
                skipped += 1
                total_bytes += size
            else:
                errors += 1
                print(f"[WARN] {fn}: {status}", flush=True)
            if idx % 100 == 0 or idx == len(filenames):
                print(
                    f"Progress: {idx}/{len(filenames)} (downloaded={downloaded}, skipped={skipped}, errors={errors})",
                    flush=True,
                )

    print(
        f"Done: total={len(filenames)}, downloaded={downloaded}, skipped={skipped}, "
        f"errors={errors}, size={total_bytes / (1024 * 1024):.2f} MiB"
    )
    return downloaded, skipped, errors


if __name__ == "__main__":
    overwrite_flag = "--overwrite" in sys.argv
    _, _, errs = sync_from_socrateai(overwrite=overwrite_flag)
    if errs > 0:
        sys.exit(1)
