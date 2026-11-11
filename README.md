# rail-pipeline

An ELT data pipeline that measures Finnish train punctuality using open data
from Fintraffic (https://www.digitraffic.fi/en/railway-traffic/).

**Status:** Week 1 of 5 - raw ingestion (bronze layer).

## What it does so far

| Script | Purpose |
|---|---|
| `src/ingest.py` | Downloads every train for one departure date and stores the response untouched in `data/bronze/` |
| `src/peek.py` | Prints a quick summary of a downloaded day, to sanity-check the data |

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python src/ingest.py --date 2026-11-09
python src/peek.py --date 2026-11-09
```

## Bronze layer layout

```
data/bronze/trains/departure_date=2026-11-09/
    trains.json.gz     # exact API response, compressed
    _metadata.json     # when it was fetched, from where, how many records, checksum
```

Data source: Fintraffic / digitraffic.fi, licensed CC BY 4.0.
