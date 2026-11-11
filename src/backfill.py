"""Download many days of train data into the bronze layer.

Reuses fetch_trains() and write_bronze() from ingest.py, so one day is always
stored the same way whether it came from the daily run or from a backfill.

Behaviour that matters in production:
  * Resumable: days that already have a _metadata.json are skipped, so a
    crashed or cancelled run continues where it stopped.
  * Polite: a short pause between requests so we don't hammer a free public API.
  * Fault tolerant: one bad day is logged and skipped, not fatal. The exit code
    is non-zero if any day failed, so a scheduler can alert on it.

Usage:
    python src/backfill.py --start 2026-10-01 --end 2026-10-31
    python src/backfill.py --start 2024-11-01            # until yesterday
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests

from ingest import fetch_trains, write_bronze, yesterday_in_helsinki


def days_between(start: date, end: date):
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)


def already_ingested(day: date, out_dir: Path) -> bool:
    partition = out_dir / "trains" / f"departure_date={day.isoformat()}"
    return (partition / "_metadata.json").exists() and (partition / "trains.json.gz").exists()


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="first date, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, default=None,
                        help="last date, YYYY-MM-DD (default: yesterday, Helsinki time)")
    parser.add_argument("--out", type=Path, default=Path("data/bronze"))
    parser.add_argument("--pause", type=float, default=1.0, help="seconds to wait between requests")
    parser.add_argument("--force", action="store_true", help="re-download days that already exist")
    args = parser.parse_args()

    end = args.end or yesterday_in_helsinki()
    if args.start > end:
        print("start date is after end date", file=sys.stderr)
        return 2

    all_days = list(days_between(args.start, end))
    todo = [d for d in all_days if args.force or not already_ingested(d, args.out)]
    print(f"{len(all_days)} days in range, {len(all_days) - len(todo)} already done, {len(todo)} to fetch")

    failed: list[tuple[date, str]] = []
    started = time.monotonic()
    for i, day in enumerate(todo, start=1):
        try:
            raw, url = fetch_trains(day)
            write_bronze(day, raw, url, args.out)
            status = f"ok ({len(raw) / 1_000_000:.1f} MB)"
        except (requests.RequestException, ValueError) as error:
            failed.append((day, str(error)))
            status = f"FAILED: {error}"

        elapsed = time.monotonic() - started
        eta_min = elapsed / i * (len(todo) - i) / 60
        print(f"[{i}/{len(todo)}] {day} {status}  (about {eta_min:.0f} min left)")
        if i < len(todo):
            time.sleep(args.pause)

    print(f"\nDone: {len(todo) - len(failed)} fetched, {len(failed)} failed.")
    for day, reason in failed:
        print(f"  {day}: {reason}")
    if failed:
        print("Re-run the same command to retry only the failed days.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
