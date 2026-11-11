"""First business question: which stations had the worst passenger delays?

Applies the rule found while profiling the raw data in week 1:
  * passenger trains only (Commuter and Long-distance), because cargo,
    shunting and track machines would distort the numbers
  * commercial stops only, because 55% of rows are trains passing timing
    points without stopping for passengers
  * arrivals with a recorded actual time

Usage:
    python src/query.py                     # all ingested days
    python src/query.py --days 30           # only the latest 30 days
    python src/query.py --min-arrivals 500  # ignore tiny stations
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

LATE_THRESHOLD_MIN = 5  # our own threshold for "late" in this report

SQL = f"""
WITH events AS (
    SELECT *
    FROM read_parquet($glob, hive_partitioning = true)
),
scope AS (
    SELECT * FROM events
    WHERE departure_date > (SELECT max(departure_date) FROM events) - $days
),
passenger_arrivals AS (
    SELECT *
    FROM scope
    WHERE train_category IN ('Commuter', 'Long-distance')
      AND commercial_stop
      AND event_type = 'ARRIVAL'
      AND actual_time IS NOT NULL
)
SELECT
    station,
    count(*)                                                     AS arrivals,
    round(avg(difference_in_minutes), 2)                         AS avg_delay_min,
    round(100.0 * avg((difference_in_minutes > {LATE_THRESHOLD_MIN})::INT), 1) AS pct_late,
    max(difference_in_minutes)                                   AS worst_delay_min
FROM passenger_arrivals
GROUP BY station
HAVING count(*) >= $min_arrivals
ORDER BY avg_delay_min DESC
LIMIT $limit
"""

SUMMARY_SQL = """
SELECT min(departure_date), max(departure_date), count(DISTINCT departure_date), count(*)
FROM read_parquet($glob, hive_partitioning = true)
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--bronze", type=Path, default=Path("data/bronze"))
    parser.add_argument("--days", type=int, default=100_000, help="only the latest N days")
    parser.add_argument("--min-arrivals", type=int, default=50)
    parser.add_argument("--limit", type=int, default=15)
    args = parser.parse_args()

    files = list((args.bronze / "stop_events").glob("departure_date=*/stop_events.parquet"))
    if not files:
        print("No Parquet files found. Run flatten.py first.", file=sys.stderr)
        return 1
    glob = (args.bronze / "stop_events" / "*" / "stop_events.parquet").as_posix()

    con = duckdb.connect()
    summary = con.execute(SUMMARY_SQL, {"glob": glob}).fetchone()
    if summary is None:
        print("Parquet files contain no rows.", file=sys.stderr)
        return 1
    first, last, n_days, n_rows = summary
    print(f"Data available: {first} to {last}, {n_days} days, {n_rows:,} stop events\n")

    params = {"glob": glob, "days": args.days, "min_arrivals": args.min_arrivals, "limit": args.limit}
    title = "all days" if args.days >= 100_000 else f"latest {args.days} days"
    print(f"Worst stations by average passenger arrival delay ({title}, "
          f"late = more than {LATE_THRESHOLD_MIN} min):")
    con.sql(SQL, params=params).show(max_width=120)
    return 0


if __name__ == "__main__":
    sys.exit(main())
