# rail-pipeline

An ELT data pipeline that measures Finnish train punctuality using open data
from Fintraffic (https://www.digitraffic.fi/en/railway-traffic/).

**Status:** Week 2 of 5 - historical backfill, Parquet, first analytics query.

## At a glance

| Metric | Value |
|---|---|
| History loaded | 1 Nov 2024 onward (741+ days) |
| Stop events | ~48.7 million rows |
| Storage | 544 MB raw JSON (gzip) -> 323 MB Parquet |
| Full scan in DuckDB | ~2.4 s on a laptop |
| Daily incremental run | 1 new day fetched + flattened in under a second |

## Pipeline so far

```
Fintraffic API --ingest/backfill--> bronze JSON (raw, per day)
                --flatten-->        bronze Parquet (one row per stop event)
                --query-->          first business answer (worst stations)
```

| Script | Purpose |
|---|---|
| `src/ingest.py` | Downloads every train for one date and stores the response untouched |
| `src/backfill.py` | Downloads a date range; resumable, polite, tolerant of single-day failures |
| `src/flatten.py` | Unnests trains into one Parquet row per stop event, with a fixed schema |
| `src/query.py` | Worst stations by passenger arrival delay, using DuckDB |
| `src/peek.py` | Quick sanity-check summary of one downloaded day |

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python src/backfill.py --start 2024-11-01
python src/flatten.py
python src/query.py --min-arrivals 500
```

## Data layout

```
data/bronze/
  trains/departure_date=YYYY-MM-DD/
      trains.json.gz        # exact API response, compressed
      _metadata.json        # fetch time, source URL, record counts, sha256
  stop_events/departure_date=YYYY-MM-DD/
      stop_events.parquet   # flattened, typed, not yet cleaned
```

## Findings from profiling the raw data

On 9 Nov 2026: 1,771 trains and 71,698 stop events. Only 1,249 trains were
passenger services, and 55% of stop events were non-commercial (trains passing
timing points). Including them distorts punctuality figures, so all metrics
filter to passenger trains at commercial stops.

![Profiling one day of raw data](docs/images/01-profiling-one-day.png)

Across two years of passenger arrivals (10.07 million rows), trains averaged
1.11 minutes late and 2.7% arrived more than 5 minutes late.

## Incremental, resumable processing

Re-running the backfill skips days already on disk, and `flatten.py` rebuilds
only partitions whose source changed. The first full flatten of 707 days took
156 s; the next daily run fetched and flattened one new day in 0.3 s.

![Incremental backfill and flatten](docs/images/02-incremental-backfill.png)

Data source: Fintraffic / digitraffic.fi, licensed CC BY 4.0.
