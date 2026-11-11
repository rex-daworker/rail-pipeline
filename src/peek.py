"""Print a quick summary of one ingested day, to sanity-check the bronze data.

Usage:
    python src/peek.py --date 2026-11-09
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
from collections import Counter
from datetime import date
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--out", type=Path, default=Path("data/bronze"))
    args = parser.parse_args()

    path = args.out / "trains" / f"departure_date={args.date.isoformat()}" / "trains.json.gz"
    if not path.exists():
        print(f"No data at {path}. Run ingest.py for this date first.", file=sys.stderr)
        return 1
    with gzip.open(path, "rb") as handle:
        trains = json.load(handle)

    rows = [(t, r) for t in trains for r in t.get("timeTableRows", [])]
    arrivals = [(t, r) for t, r in rows if r.get("type") == "ARRIVAL"]
    missing_actual = sum(1 for _, r in rows if not r.get("actualTime"))

    print(f"\n=== {args.date} ===")
    print(f"Trains:            {len(trains)}")
    print(f"Stop events:       {len(rows)}")
    print(f"Cancelled trains:  {sum(1 for t in trains if t.get('cancelled'))}")
    print(f"Rows with no actual time: {missing_actual} "
          f"({100 * missing_actual / max(len(rows), 1):.1f}%)  <- mess we clean in week 3")

    print("\nTrains by category:")
    for category, count in Counter(t.get("trainCategory", "?") for t in trains).most_common():
        print(f"  {category:<20} {count}")

    print("\nFields on a train:      ", ", ".join(k for k in trains[0] if k != "timeTableRows"))
    print("Fields on a stop event: ", ", ".join(sorted({k for _, r in rows for k in r})))

    late = sorted((x for x in arrivals if isinstance(x[1].get("differenceInMinutes"), int)),
                  key=lambda x: x[1]["differenceInMinutes"], reverse=True)[:5]
    print("\nFive latest arrivals of the day:")
    for train, row in late:
        print(f"  {train.get('trainType', '?')} {train.get('trainNumber')} at "
              f"{row.get('stationShortCode')}: {row['differenceInMinutes']} min late")
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
