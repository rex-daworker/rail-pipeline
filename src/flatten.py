"""Flatten bronze JSON into Parquet: one row per stop event.

The API nests stop events inside each train (a train has a list of
timeTableRows). Analytics tools want flat tables, so we "unnest" that list:
each stop becomes its own row, with the train's details copied onto it.

This is still bronze: we change the SHAPE and the FILE FORMAT, not the meaning.
Nothing is filtered or corrected here. Cleaning happens in dbt (week 3).

Why read every field as raw JSON first? Schema drift. If one day's data is
missing a field, automatic type guessing would produce a different table shape
for that day and break later queries. Extracting fields by name gives NULL for
anything missing, so every day has exactly the same columns.

Usage:
    python src/flatten.py            # only days that are new or changed
    python src/flatten.py --force    # rebuild everything
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import duckdb

FLATTEN_SQL = """
COPY (
    SELECT
        CAST(t.departureDate AS DATE)                         AS departure_date,
        t.trainNumber                                         AS train_number,
        t.trainType                                           AS train_type,
        t.trainCategory                                       AS train_category,
        NULLIF(t.commuterLineID, '')                          AS commuter_line_id,
        t.operatorShortCode                                   AS operator,
        t.timetableType                                       AS timetable_type,
        t.cancelled                                           AS train_cancelled,
        t.version                                             AS api_version,
        u.stop_seq                                            AS stop_sequence,
        u.r ->> 'stationShortCode'                            AS station,
        u.r ->> 'type'                                        AS event_type,
        CAST(u.r ->> 'scheduledTime' AS TIMESTAMPTZ)          AS scheduled_time,
        CAST(u.r ->> 'actualTime' AS TIMESTAMPTZ)             AS actual_time,
        CAST(u.r ->> 'liveEstimateTime' AS TIMESTAMPTZ)       AS live_estimate_time,
        CAST(u.r ->> 'differenceInMinutes' AS INTEGER)        AS difference_in_minutes,
        CAST(u.r ->> 'cancelled' AS BOOLEAN)                  AS stop_cancelled,
        CAST(u.r ->> 'commercialStop' AS BOOLEAN)             AS commercial_stop,
        CAST(u.r ->> 'trainStopping' AS BOOLEAN)              AS train_stopping,
        u.r ->> 'commercialTrack'                             AS track,
        CAST(u.r ->> 'unknownDelay' AS BOOLEAN)               AS unknown_delay,
        u.r -> 'causes'                                       AS causes_json
    FROM read_json(
        $src,
        format = 'array',
        columns = {
            departureDate: 'VARCHAR', trainNumber: 'INTEGER', trainType: 'VARCHAR',
            trainCategory: 'VARCHAR', commuterLineID: 'VARCHAR', operatorShortCode: 'VARCHAR',
            timetableType: 'VARCHAR', cancelled: 'BOOLEAN', version: 'BIGINT',
            timeTableRows: 'JSON[]'
        }
    ) AS t,
    LATERAL (
        SELECT unnest(t.timeTableRows) AS r,
               generate_subscripts(t.timeTableRows, 1) AS stop_seq
    ) AS u
) TO '{dst}' (FORMAT parquet, COMPRESSION zstd)
"""


def needs_build(src: Path, dst: Path, force: bool) -> bool:
    return force or not dst.exists() or dst.stat().st_mtime < src.stat().st_mtime


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--bronze", type=Path, default=Path("data/bronze"))
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    sources = sorted((args.bronze / "trains").glob("departure_date=*/trains.json.gz"))
    if not sources:
        print("No bronze files found. Run ingest.py or backfill.py first.", file=sys.stderr)
        return 1

    con = duckdb.connect()
    built = skipped = 0
    started = time.monotonic()
    for src in sources:
        partition = src.parent.name  # e.g. departure_date=2026-11-09
        dst_dir = args.bronze / "stop_events" / partition
        dst = dst_dir / "stop_events.parquet"
        if not needs_build(src, dst, args.force):
            skipped += 1
            continue
        dst_dir.mkdir(parents=True, exist_ok=True)
        tmp = dst_dir / "stop_events.parquet.tmp"
        # COPY ... TO cannot take the output path as a parameter, so it is
        # formatted in; it comes from our own folder names, never user input.
        con.execute(FLATTEN_SQL.replace("{dst}", tmp.as_posix()), {"src": src.as_posix()})
        tmp.replace(dst)
        result = con.execute("SELECT count(*) FROM read_parquet(?)", [dst.as_posix()]).fetchone()
        rows = result[0] if result else 0
        built += 1
        print(f"{partition}: {rows:,} rows, {dst.stat().st_size / 1_000_000:.1f} MB")

    print(f"\nBuilt {built}, skipped {skipped} unchanged, in {time.monotonic() - started:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
