# PROGRESS — overnight build log

## What Pratham needs to do in the morning
_(final list is written at the end of the run — see bottom of this section if the run is still going)_

- Nothing is blocking yet. Run still in progress.

## Status by stage
| Stage | Status | Notes |
|---|---|---|
| 0. Docker (spark + mongo) | ✅ done | Spark 4.0.0-preview2 (local[*], 8 cores, 4g driver), MongoDB 7.0.48, Jupyter on :8888 (token `bigdata`) |
| Downloads (all 8 sources) | ✅ done | NASA FIRMS worked through the API — **no archive request needed** |
| 01 ingest | ✅ done | 15 staging tables, 1.0 GB |
| 02 clean | ⏳ | |
| 03 join & enrich | ⏳ | |
| 04 aggregate | ⏳ | |
| 05 patterns & events | ⏳ | |
| 06 clustering | ⏳ | |
| 07 prediction | ⏳ | |
| 08 benchmark | ⏳ | |
| 09 findings | ⏳ | |
| 10 MongoDB queries | ⏳ | |
| README / VIVA_NOTES | ⏳ | |

## Machine facts found at start (2026-12-06, ~02:00 IST)
- Docker Desktop: 8 CPUs, **8 GB RAM** for the WSL VM (half of the 16 GB laptop) → `spark.driver.memory = 4g`
  (spec says "half the RAM", but the container can only use what Docker's VM has; 4g leaves room for Python workers + MongoDB).
- Host had only ~2.5 GB RAM free and **~20 GB free disk on C:** → disk was the main constraint (12 GB free after downloads + ingest).

## Data sources
| # | Source | Status | Raw rows | Raw size | Years | Notes |
|---|---|---|---|---|---|---|
| 1a | CPCB 15-min archive (Vonter releases) | ✅ | 139,326,351 (15-min) → 34,976,798 station-hours | 3.8 GB | 2015–2025 | ~550 stations. Not in the spec's URL list, but the same repo; has real pollutant concentrations, so it is the main source |
| 1b | CPCB hourly AQI (`cpcb-aqi.csv.gz`) | ✅ | 562,878 station-days → 12,473,541 station-hours | 17 MB | 2017–2023 | AQI index only (no concentrations) |
| 2 | Kaggle air quality (rohanrao) | ✅ | station_hour 2,589,083; city_hour 707,875; station_day 108,035; city_day 29,531; stations 230 | 283 MB | 2015–2020 | |
| 3 | Kaggle noise (rohanrao) | ✅ | 5,005 station-months; 70 stations | 140 KB | 2011–2018 | **monthly** day/night Leq — so noise is joined at city × month, not city × day |
| 4 | OpenAQ archive (S3) | ✅ | 651,164 readings, 10,976 daily files, 23 locations | 25 MB | 2021–2025 | only **non-CPCB** reference monitors in focus cities (US-embassy AirNow/StateAir, CAAQM, data.gov.in); OpenAQ's 150 "CPCB" locations duplicate source 1a. Full list of 787 Indian locations kept for coordinates |
| 5 | Open-Meteo weather | ✅ | 675,024 city-hours | 11 MB | 2015–2025 | 7 focus cities; incl. boundary-layer height |
| 6 | NASA FIRMS MODIS | ✅ | 1,577,513 fire detections | 71 MB | 2015–2025 | via area API (5-day windows), India bounding box |
| 7 | Calendar (holidays + festivals) | ✅ | 233 events (55 festival days) | 13 KB | 2015–2025 | hand-checked Diwali/Holi/Dussehra/Ganesh Chaturthi dates |
| 8 | Lockdown phases | ✅ | 5 phases | <1 KB | 2020 | |
| 9 | Station metadata | ⏳ | built in 02 | | | |

## Problems and fixes
1. **`PYTHONPATH` override broke `import pyspark`** in `docker compose exec`. The image only sets Spark's Python path in a
   notebook start hook. Fix: compose sets `PYTHONPATH=/usr/local/spark/python:…py4j…zip:/home/jovyan/work`.
2. **Image ships Spark 4.0.0-preview2** (the `python-3.11` tag). Spark 4 turns ANSI SQL mode on by default; turned it off
   in `spark_session.py` so junk strings in raw data become NULL instead of crashing a job.
3. **FIRMS API now allows max 5 days per request** (was 10). Script changed to 5-day windows; ~800 requests, ~35 min.
4. **Column names with a dot** (`PM2.5 (µg/m³)`) need backticks in `F.col()`.
5. **CPCB file stores missing values as NaN, not NULL**; `avg()` would return NaN. Converted NaN → NULL before averaging.
6. **UTC → IST year boundary**: the first 5.5 h of 1 Jan IST sit in the previous year's UTC file. Writing with
   per-partition overwrite would have deleted them; changed to "delete once, then append".
7. **Small-files problem with OpenAQ** (11,000 files of ~500 bytes): Spark spent 30+ minutes just listing files over the
   Windows bind mount. Fix: consolidate into one Parquet per location with pyarrow, then Spark reads 23 files (seconds).
   Good viva example of why big-data systems prefer few large files.
8. **Open-Meteo Parquet `time` is nanoseconds** (pandas default); Spark only has microsecond timestamps → read as long
   with `spark.sql.legacy.parquet.nanosAsLong` and convert explicitly. Humidity/wind direction are int64 in the files.
9. **FIRMS acquisition times are UTC**: parsed with an explicit `+0000` offset (parsing plain text would treat it as IST).
10. **Disk full → Docker Desktop crashed (~04:00).** The first `02_clean` run sorted all 35 M CPCB rows at once for
    the window rules; Spark spilled ~18 GB of temp files into the container's `/tmp`. That lives inside Docker's virtual
    disk `C:\Users\prath\AppData\Local\Docker\wsl\disk\docker_data.vhdx`, which grew to **26.6 GB** and filled C:
    (0.2 GB left). Docker Desktop could not start.
    Fixes: (a) deleted the raw CPCB 15-min files (3.6 GB) — `staging/cpcb_hourly` was already built and verified, and
    `python -m src.download.cpcb` re-downloads them (idempotent); (b) restarted Docker Desktop (`wsl --shutdown` + start)
    and recreated the spark container, which dropped the stale spill (the VHDX now has ~15 GB free *inside*, so it
    won't grow again); (c) `02_clean` now cleans **one year at a time** (≤ 5 M rows per sort); (d) benchmark scratch
    files go to `/tmp` inside the container instead of the project folder.
    The VHDX file itself does not shrink automatically — compacting it needs admin rights (see morning list).
