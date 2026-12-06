# PROGRESS — overnight build log

## What Pratham needs to do in the morning
**All stages 0–10, README, VIVA_NOTES and the data-quality report are done and committed. Nothing was pushed.**

1. **Free up disk space on C: (important).** C: has only ~1.6 GB free. Docker's virtual disk
   `C:\Users\prath\AppData\Local\Docker\wsl\disk\docker_data.vhdx` has grown to **~31 GB**. Most of that is space Spark
   used and freed, but the file never shrinks on its own. Compacting it needs admin rights, which this session did not
   have. In an **Administrator PowerShell**, with Docker Desktop quit:
   ```powershell
   wsl --shutdown
   Optimize-VHD -Path "$env:LOCALAPPDATA\Docker\wsl\disk\docker_data.vhdx" -Mode Full
   ```
   If `Optimize-VHD` is missing (it needs the Hyper-V tools), use `diskpart` instead:
   `select vdisk file="C:\Users\prath\AppData\Local\Docker\wsl\disk\docker_data.vhdx"`, `attach vdisk readonly`,
   `compact vdisk`, `detach vdisk`, `exit`. Then start Docker Desktop and run `docker compose up -d`.
   MongoDB's results are in a named volume inside that disk; compacting does not delete them.
2. **Review and push** when happy: `git log origin/main..HEAD --oneline` lists the unpushed commits (one per stage + fixes), then `git push`.
   I checked that `.env` was never committed and that no key value appears in any tracked file.
3. **Look at the results:** Jupyter at <http://localhost:8888> (token `bigdata`). The notebooks in `notebooks/` are
   saved with their outputs. The interactive cluster map is `reports/figures/06_clusters_map.html`. For your viva,
   start with `README.md` and `reports/VIVA_NOTES.md`.
4. **Optional exact rebuild (only if you have ~20 GB free).** To stay within the disk, years 2015–2024 of the CPCB
   hourly table were time-corrected in place (`src/fix_cpcb_timezone.py`, −5 h shift) instead of rebuilt from the
   15-min files. The raw files and some intermediate tables were deleted (all regenerable; see problems 15–16 below).
   The effect is tiny: CPCB vs Kaggle r = 0.986. For a byte-exact rebuild:
   `python -m src.download.cpcb`, `python -m src.download.kaggle_data`, then run 01 with `REBUILD_CPCB = True`,
   02 and 03 with `RESUME = False`, then 04–10.
5. **Things worth deciding for the report:**
   - Byrnihat ranks #1 on only 3 years of data. Either keep it with that caveat (as the README does) or require
     ≥ 5 years for the ranking.
   - The prediction gain over the baseline is modest (−5 % MAE). That is honest, and the notes explain why.
6. **No action needed:** NASA FIRMS worked through the API (no archive request was needed), and every source
   downloaded successfully.

## Status by stage
| Stage | Status | Notes |
|---|---|---|
| 0. Docker (spark + mongo) | ✅ done | Spark 4.0.0-preview2 (local[*], 8 cores, 4g driver), MongoDB 7.0.48, Jupyter on :8888 (token `bigdata`) |
| Downloads (all 8 sources) | ✅ done | NASA FIRMS worked through the API — **no archive request needed** |
| 01 ingest | ✅ done | 15 staging tables, 1.0 GB |
| 02 clean | ✅ done | 588 stations; CPCB 22.1 M clean station-hours; per-year + resumable |
| 03 join & enrich | ✅ done | 22,389,990 rows × 53 cols; lag check peaks at 0/−1 h (r 0.984–0.986) after TZ fix |
| 04 aggregate | ✅ done | station_hour_dow 97,667 rows; station_day, city_day, city_month, city_year, national_daily |
| 05 patterns & events | ✅ done | 254 cities ranked; Diwali median jump +67%; Lockdown 1 PM2.5 −47%, NO2 −49%; 10 Mongo collections |
| 06 clustering | ✅ done | 541 stations, K=3 (silhouette 0.27; K=2 rejected as too coarse); cleaner south/coast, moderate background, high-PM winter smog |
| 07 prediction | ✅ done | 138k train / 102k test station-days; RF MAE 13.57 vs baseline 14.29 (−5%), RMSE −8%; GBT not better than baseline on MAE |
| 08 benchmark | ⏳ | |
| 09 findings | ✅ done | fig1–fig6 + `reports/findings.json` (read back from MongoDB) |
| 10 MongoDB queries | ✅ done | 18 collections; find / aggregate (`$group`, `$median`) / index + `explain()` examples |
| README / VIVA_NOTES | ✅ done | README with data table, mermaid pipeline, 6 charts, benchmark, reproduce steps, limitations |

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
| 9 | Station metadata | ✅ | 588 stations (CPCB 565 + Kaggle-only + OpenAQ-only); 222/230 Kaggle matched to CPCB; 541 CPCB with coordinates | – | – | built in 02 | 6 OpenAQ twins of CPCB stations dropped (problem 17) |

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
11. **Quadratic window frame (02 ran > 8 min on 250k rows).** `first(…) over (1 row ahead … unbounded following)`
    is recomputed for every row by Spark (O(n²) per station). Replaced by `last(…)` over the *reversed* order with
    an `(unbounded preceding … −1)` frame, which Spark evaluates incrementally. A year now cleans in 1–3 minutes.
12. **CPCB archive timestamps are IST, not UTC** (its DATA.md and Parquet type say UTC). Found by the lag check in
    03: CPCB vs Kaggle PM2.5 correlation was 0.79 at 0 h but 0.986 at a 4–5 h shift, and CPCB ozone peaked at
    19–20 h (physically wrong; Kaggle's peaks at 14–15 h, as photochemistry predicts). Fix: 01 now re-reads the
    value as IST (`to_utc_timestamp(ts, 'Asia/Kolkata')`); the already-built hourly table was corrected once with
    `src/fix_cpcb_timezone.py` (−5 h, hour values centred on the hour ±30 min, because the raw files were already
    deleted). 02–04 re-run afterwards.
13. **Diwali 2024 appeared twice** (Oct 31 from our table, Nov 1 from the `holidays` package as a national holiday).
    All consumers now use `event = 'Diwali' AND event_type = 'festival'`.
14. CPCB/Kaggle values are already clipped by the CPCB portal to 0.01–1000 µg/m³, so the negative/PM2.5-cap rule removes
    nothing there; it does remove 14,497 bad PM2.5 values (e.g. −999 codes) from OpenAQ.
15. **Disk full again (~05:48) → Docker crashed a second time.** The Docker virtual disk grew another 2.1 GB
    (26.6 → 28.7 GB): the VM's filesystem does not reliably reuse freed blocks, and the VHDX is not sparse
    (`fstrim` did not shrink it). C: also holds a 15.8 GB pagefile and 6.3 GB hibernation file (system, left alone).
    Fixes: Spark's spill directory moved to the project folder (`spark.local.dir = data/_spark_tmp`, NTFS: space comes
    back when files are deleted; cleared before each notebook run); benchmark uses gzip CSV, no full copy, and deletes
    its scratch files. **Deleted to make room (all regenerable):** stale `processed/observations_enriched` (pre-fix),
    raw Kaggle CSVs (`python -m src.download.kaggle_data` re-downloads in ~1 min), `staging/cpcb_aqi` and
    `staging/kaggle_city_hour` (not used downstream), and after 02: `staging/cpcb_hourly`
    (rebuild = re-download CPCB raw + 01 with `REBUILD_CPCB = True`).
16. **Disk guard stopped 02 (06:17) and 03 (07:14)** before the disk filled. Both notebooks are now **resumable**
    (`RESUME = True`): years already committed are kept, so a stopped run continues where it left off.
    To make room, intermediate partitions that had already been consumed were deleted:
    `staging/cpcb_hourly` (all years, after 02) and `staging/clean/cpcb` years merged into the enriched table
    (kept: 2019 for the lag check, 2025). Effect: **02 and 03 cannot be re-run from scratch without re-downloading
    CPCB raw and re-running 01** (`REBUILD_CPCB = True`, then `RESUME = False` in 02/03). The final tables are complete.
    In the data-quality report, the CPCB rule counts come from the first complete 02 run (identical rules; the later
    −5 h time shift does not change them), and the 03 union count comes from the pre-fix run.
17. **Six OpenAQ monitors were duplicates of CPCB stations** (found while checking 05: a Hosur, Tamil Nadu monitor
    showed up in the Bengaluru heatmap). OpenAQ republishes some CPCB-network monitors (IITM, DPCC, TNPCB) under other
    providers and spellings, so the name match in 02 missed them; they sit 0–0.1 km from a CPCB station, correlate
    r ≈ 0.96 with it and add only ~139 extra hours. As separate stations they double-counted sites in city averages and
    two were put in the wrong city (Hosur → "Bengaluru", Nerul/Navi Mumbai → "Mumbai"). Fix: 02 now drops OpenAQ
    monitors < 0.5 km from a CPCB station; the already-built tables were patched once with `src/fix_openaq_twins.py`
    (clean/openaq 220,278 → 198,867 rows; enriched 22,389,990 → **22,368,579** rows); 04 and 05 re-run.
