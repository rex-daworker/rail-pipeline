# rail-pipeline

An ELT data pipeline that measures Finnish train punctuality using open data
from Fintraffic (https://www.digitraffic.fi/en/railway-traffic/).

**Status:** Week 2 of 5 - historical backfill, Parquet, first analytics query.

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

python src/backfill.py --start 2026-10-01 --end 2026-10-31
python src/flatten.py
python src/query.py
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

Data source: Fintraffic / digitraffic.fi, licensed CC BY 4.0.
