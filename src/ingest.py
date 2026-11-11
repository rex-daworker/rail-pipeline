"""Ingest one day of Finnish train data into the bronze layer.

Bronze = the raw API response, stored exactly as received. We never clean or
edit it here. If a later cleaning step has a bug, we can re-run it from this
untouched copy without downloading anything again.

Usage:
    python src/ingest.py                    # yesterday (Helsinki time)
    python src/ingest.py --date 2026-11-09
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

API_BASE = os.environ.get("RAIL_API_BASE", "https://rata.digitraffic.fi/api/v1")
# Fintraffic asks every client to identify itself with this header.
HEADERS = {"Digitraffic-User": "rex-daworker/rail-pipeline"}
MAX_ATTEMPTS = 4
TIMEOUT_SECONDS = 60


def yesterday_in_helsinki() -> date:
    return datetime.now(ZoneInfo("Europe/Helsinki")).date() - timedelta(days=1)


def fetch_trains(day: date) -> tuple[bytes, str]:
    """Download all trains for one departure date. Returns (raw bytes, url).

    Retries on temporary problems (network errors, 429 rate limit, 5xx server
    errors) with a growing wait: 2s, 4s, 8s. Fails fast on 4xx client errors,
    because retrying a bad request never fixes it.
    """
    url = f"{API_BASE}/trains/{day.isoformat()}"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(url, headers=HEADERS, timeout=TIMEOUT_SECONDS)
            if response.status_code == 429 or response.status_code >= 500:
                raise requests.HTTPError(f"temporary HTTP {response.status_code}")
            response.raise_for_status()
            return response.content, url
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as error:
            status = getattr(getattr(error, "response", None), "status_code", None)
            permanent = status is not None and 400 <= status < 500 and status != 429
            if permanent or attempt == MAX_ATTEMPTS:
                raise
            wait = 2**attempt
            print(f"  attempt {attempt} failed ({error}); retrying in {wait}s")
            time.sleep(wait)
    raise RuntimeError("unreachable")


def write_bronze(day: date, raw: bytes, url: str, out_dir: Path) -> Path:
    """Validate the payload, then write it plus a metadata file.

    The folder name `departure_date=YYYY-MM-DD` is called Hive partitioning.
    Query engines understand it and can skip whole folders when you filter by
    date, which is what keeps queries fast as the data grows.
    """
    trains = json.loads(raw)
    if not isinstance(trains, list):
        raise ValueError(f"expected a JSON list of trains, got {type(trains).__name__}")
    if not trains:
        raise ValueError(f"API returned zero trains for {day}; refusing to store an empty day")

    partition = out_dir / "trains" / f"departure_date={day.isoformat()}"
    partition.mkdir(parents=True, exist_ok=True)

    # Write to a temp file first, then rename. A crash mid-write can then never
    # leave a half-written file that looks valid. Re-running the same date
    # simply replaces it (the script is "idempotent": safe to run twice).
    data_path = partition / "trains.json.gz"
    temp_path = partition / "trains.json.gz.tmp"
    with gzip.open(temp_path, "wb") as handle:
        handle.write(raw)
    os.replace(temp_path, data_path)

    metadata = {
        "source_url": url,
        "departure_date": day.isoformat(),
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "train_count": len(trains),
        "stop_event_count": sum(len(t.get("timeTableRows", [])) for t in trains),
        "raw_bytes": len(raw),
        "sha256": hashlib.sha256(raw).hexdigest(),
    }
    (partition / "_metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    return data_path


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--date", type=date.fromisoformat, default=None,
                        help="departure date as YYYY-MM-DD (default: yesterday, Helsinki time)")
    parser.add_argument("--out", type=Path, default=Path("data/bronze"),
                        help="bronze root folder (default: data/bronze)")
    args = parser.parse_args()
    day = args.date or yesterday_in_helsinki()

    print(f"Fetching trains for {day} ...")
    try:
        raw, url = fetch_trains(day)
        path = write_bronze(day, raw, url, args.out)
    except (requests.RequestException, ValueError) as error:
        print(f"FAILED: {error}", file=sys.stderr)
        return 1

    meta = json.loads((path.parent / "_metadata.json").read_text())
    print(f"OK: {meta['train_count']} trains, {meta['stop_event_count']} stop events, "
          f"{meta['raw_bytes'] / 1_000_000:.1f} MB raw -> {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
