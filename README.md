# India air quality & noise: a big-data pipeline (2015–2025)

**What this is.** A PySpark + MongoDB pipeline that collects eleven years of Indian air-quality data from eight
public sources, cleans and merges them into one hourly table, and uses it to answer a set of questions:
- Which cities are worst, and when?
- How much do Diwali, the 2020 lockdown, weather and stubble burning change pollution?
- How loud are Indian cities?
- Which stations behave alike?
- Can tomorrow's PM2.5 be predicted?

The core table has **22.4 million station-hours** from **588 monitoring stations** in **293 cities**. Raw and
cleaned data are stored as partitioned Parquet; all results (rankings, clusters, predictions, benchmark numbers)
are written to MongoDB. Everything runs locally in Docker on a 16 GB laptop.

> Design decisions, examiner-style Q&A and the story behind each stage: [reports/VIVA_NOTES.md](reports/VIVA_NOTES.md).
> Rows in/out and rows removed per cleaning rule: [reports/data_quality_report.md](reports/data_quality_report.md).
> Build log, problems and fixes: [PROGRESS.md](PROGRESS.md).

## Data

| # | Source | What | Rows used | Size (raw) | Years |
|---|---|---|---|---|---|
| 1a | CPCB 15-min archive (Vonter, GitHub releases) | PM2.5, PM10, NO, NO2, NOx, NH3, SO2, CO, O3, BTX at ~550 stations | 139.3 M 15-min readings → 35.0 M station-hours | 3.8 GB | 2015–2025 |
| 1b | CPCB hourly AQI (`cpcb-aqi.csv.gz`) | AQI index only | 562,878 station-days | 17 MB | 2017–2023 |
| 2 | Kaggle *Air Quality Data in India* (rohanrao) | station/city × hour/day | 2,589,083 station-hours (+ city/day tables) | 283 MB | 2015–2020 |
| 3 | Kaggle *Noise Monitoring Data in India* (rohanrao) | monthly day/night Leq at 70 stations, 7 metros | 5,005 station-months | 140 KB | 2011–2018 |
| 4 | OpenAQ archive (AWS S3, v3 API for locations) | non-CPCB reference monitors in focus cities (US embassy, IITM...) | 651,164 readings → 198,867 station-hours | 25 MB | 2021–2025 |
| 5 | Open-Meteo historical API | hourly temperature, humidity, rain, wind, boundary-layer height | 675,024 city-hours (7 cities) | 11 MB | 2015–2025 |
| 6 | NASA FIRMS (MODIS, area API) | active-fire detections over India | 1,577,513 → 1,509,729 after confidence filter | 71 MB | 2015–2025 |
| 7 | Calendar | holidays + hand-checked Diwali/Holi/Dussehra/Ganesh dates | 233 events | 13 KB | 2015–2025 |
| 8 | Lockdown phases | 2020 Lockdown 1–4, Unlock 1 | 5 | <1 KB | 2020 |
| 9 | Station dimension (built) | ID mapping CPCB ↔ Kaggle ↔ OpenAQ, coordinates | 588 stations | – | – |

**Output:** `processed/observations_enriched`: 22,368,579 rows × 53 columns, Parquet partitioned by `year`/`month`
(1.1 GB). Focus cities: Delhi, Mumbai, Bengaluru, Chennai, Kolkata, Hyderabad, Lucknow.

## Pipeline

```mermaid
flowchart LR
  subgraph Download["src/download/ (idempotent scripts)"]
    A1[CPCB 15-min + AQI] --> R[(data/raw)]
    A2[Kaggle air + noise] --> R
    A3[OpenAQ S3] --> R
    A4[Open-Meteo] --> R
    A5[NASA FIRMS] --> R
    A6[Calendar + lockdown] --> R
  end
  R --> N1[01 ingest<br/>raw → staging Parquet]
  N1 --> N2[02 clean<br/>stations dimension,<br/>outliers, stuck sensors,<br/>short-gap interpolation]
  N2 --> N3[03 join & enrich<br/>priority merge,<br/>broadcast joins]
  N3 --> P[(observations_enriched<br/>Parquet year/month)]
  P --> N4[04 aggregate<br/>Spark SQL]
  N4 --> N5[05 patterns & events]
  N4 --> N6[06 K-Means clustering]
  N4 --> N7[07 MLlib prediction]
  P --> N8[08 pandas vs Spark benchmark]
  N5 & N6 & N7 & N8 --> M[(MongoDB<br/>results)]
  M --> N9[09 findings / charts]
  M --> N10[10 MongoDB queries]
```

## Key findings

**1. The Indo-Gangetic Plain dominates the ranking.** Delhi has the highest 2015–2025 mean PM2.5 of the 133 ranked
cities (111 µg/m³, almost 3× the national annual standard of 40); all of the top 15 are in the Indo-Gangetic Plain or
the Delhi NCR. Bengaluru is the cleanest focus city (34, rank 103). 101 of the 133 cities have a falling trend.
*Only cities with at least 5 years of data are ranked (`config.yaml → ranking.min_years`), so a city is never ranked on
two or three unusual years; this leaves out e.g. Byrnihat (128 µg/m³, data only 2023–2025).*

![city ranking](reports/figures/fig1_city_ranking.png)

**2. Winter nights are the worst time; monsoon afternoons the best.** In Delhi, November mornings average
261 µg/m³; August afternoons 31. At night the boundary layer (the well-mixed air near the ground) collapses and
traps emissions. Bengaluru's pattern is the same shape at a fifth of the level.

![hour × month](reports/figures/fig2_hour_month_heatmap.png)

**3. Diwali adds a sharp, short spike.** Median jump from the week before to the peak is +67 % across 1,375
city-years (+92 % in the focus cities); the level is back to normal within a week in 71 % of cases.
The highest peak: Faridabad 2021, 554 µg/m³ (daily mean).

![Diwali](reports/figures/fig3_diwali.png)

**4. The 2020 lockdown was a natural experiment.** Against the same dates in 2018–19, the median city saw PM2.5
−47 %, PM10 −53 %, NO2 −48 %, but O3 only −15 % (and up in some cities). NO2 is the traffic gas and short-lived;
ozone rises when less NO is around to destroy it.

![Lockdown](reports/figures/fig4_lockdown.png)

**5. Stubble fires are linked to Delhi's PM2.5, but only modestly.** In the burning season the correlation
between Punjab + Haryana fire counts and Delhi PM2.5 grows with a 1–3 day lag (Spearman 0.16 → 0.30), as smoke
travels. Fire detections fell from ~20,000 (2021) to ~4,100 (2025) while Delhi's season PM2.5 stayed near
190 µg/m³: fires are one source among many.

![Stubble](reports/figures/fig5_stubble.png)

**6. Bengaluru: go out between 14:00 and 17:00, avoid 20:00–23:00.** Hombegowda Nagar is the cleanest station,
RVCE-Mailasandra the dirtiest (evening peak above 55 µg/m³).

![Bengaluru](reports/figures/fig6_bengaluru.png)

**Also:**
* **Weather.** Rain (−0.59), humidity (−0.50) and wind (−0.39) have the strongest Spearman correlations with daily PM2.5.
* **Noise.** Monthly noise means are above the CPCB limit in 60–93 % of station-months; residential and silence zones are 9–17 dB over.
* **Clustering (K-Means, K = 3, chosen by elbow + silhouette).** The 541 stations split into "cleaner (mostly southern / coastal)", "moderate urban background" and "high PM, winter smog (mostly Indo-Gangetic)".
* **Prediction.** A Random Forest beats "tomorrow = today" by 5 % MAE / 8 % RMSE on 2023–25 (train ≤ 2022): a modest but honest gain, mostly in Delhi.

| Next-day PM2.5 (test 2023–2025, 101,800 station-days) | MAE | RMSE | R² |
|---|---|---|---|
| Baseline: tomorrow = today | 14.29 | 27.29 | 0.82 |
| GBTRegressor | 14.64 | 26.90 | 0.83 |
| **RandomForestRegressor** | **13.57** | **25.12** | **0.85** |

## Benchmark: pandas vs PySpark

Task: mean PM2.5 per city × hour of day. pandas runs in a child process that is killed above 3.5 GB; Spark runs
`local[*]` (8 cores, 4 GB driver) in the same container. Times are seconds (best of a warm run); memory is peak RSS.

| Rows | PySpark | pandas | PySpark peak | pandas peak |
|---|---|---|---|---|
| 100 k | 1.8 s | 0.2 s | 1.0 GB | 0.2 GB |
| 1 M | 1.4 s | 0.5 s | 1.0 GB | 0.2 GB |
| 10 M | 4.0 s | 3.5 s | 1.3 GB | 0.7 GB |
| 22.4 M (3 columns) | 24.8 s | 9.3 s | 1.8 GB | 1.4 GB |
| 22.4 M, **whole table (53 columns)** | 29.9 s ✅ | **killed: out of memory** after 12.5 s | 1.5 GB | > 3.5 GB |

| Partition pruning (one month, Nov 2023) | Time |
|---|---|
| Partitioned Parquet, `WHERE year=2023 AND month=11`: reads 1 of 137 files | **1.0 s** |
| Same query over all months of Parquet | 12.9 s |
| Gzip CSV copy: must decompress and parse every line | 14.8 s |
| (One-off partition discovery: listing 132 folders over the Windows bind mount) | 11.2 s |

**Reading it honestly:** when the data fits in RAM, pandas is faster on one laptop, because Spark pays a fixed cost
per job (planning, task start-up, the shuffle for `groupBy`). Spark's advantages show up in three places:
- its memory stays bounded, so it finishes the whole-table job where pandas runs out of memory;
- it reads only the columns and partitions a query needs (column + partition pruning);
- the same code scales out to a cluster.

![benchmark](reports/figures/08_benchmark.png)

## How to reproduce

**Needs:** Docker Desktop (≥ 8 GB RAM for its VM), ~25 GB free disk while building (the CPCB raw archive is 3.8 GB,
and Spark spills during the per-year cleaning), and free API keys.

1. **Keys.** Create `.env` in the project root (it is gitignored):
   ```
   KAGGLE_API_TOKEN=...      # kaggle.com → Settings → API
   OPENAQ_API_KEY=...        # explore.openaq.org → account
   FIRMS_MAP_KEY=...         # firms.modaps.eosdis.nasa.gov/api/map_key
   ```
2. **Start the containers:**
   ```
   docker compose up -d --build
   ```
   Jupyter Lab: <http://localhost:8888> (token `bigdata`). Spark UI while a job runs: <http://localhost:4040>.
   MongoDB: `mongodb://localhost:27017` from the host, `mongodb://mongo:27017` from the Spark container.
3. **Work inside the container from VS Code (optional).** Install the *Dev Containers* extension.
   Then run **Dev Containers: Attach to Running Container…** from the Command Palette, pick `india-air-spark`, and open
   `/home/jovyan/work`. Notebooks then run on the container's Python kernel.
4. **Download** (each script skips files it already has, retries, and prints sizes and row counts):
   ```
   docker compose exec spark python -m src.download.cpcb
   docker compose exec spark python -m src.download.kaggle_data
   docker compose exec spark python -m src.download.openaq
   docker compose exec spark python -m src.download.open_meteo
   docker compose exec spark python -m src.download.firms
   docker compose exec spark python -m src.download.calendar_events
   ```
5. **Run the notebooks in order** `01_ingest` … `10_mongodb_queries`: open them in Jupyter, or run headless with
   `docker compose exec spark bash run_notebook.sh 01_ingest`.
   The notebooks are kept as jupytext `.py` files in `notebooks/py/`; `run_notebook.sh` turns them into `.ipynb` and runs them.
   02 and 03 process one year at a time and can resume (`RESUME = True`); set `RESUME = False` for a full rebuild.
6. **Smoke test:** `docker compose exec spark python -m src.smoke_test` (Spark + MongoDB round trip);
   unit test of the cleaning rules: `docker compose exec spark python -m tests.test_cleaning`.

## Repository layout

```
config.yaml          dates, paths, focus cities, source URLs, cleaning thresholds
src/download/        one script per source
src/cleaning.py      shared cleaning rules (outliers, stuck sensors, gap interpolation)
src/spark_session.py SparkSession builder (4 GB driver, IST time zone, spill to data/_spark_tmp)
src/utils.py         config, logging, data-quality bookkeeping, MongoDB helpers
notebooks/           01–10 (.ipynb with outputs) and py/ (jupytext sources)
reports/             figures, data_quality_report.md, VIVA_NOTES.md, findings.json
data/                gitignored: raw/, staging/, processed/
```

## Limitations

* **Station coverage is uneven.** Delhi has ~40 stations from 2015; many cities have only one or two, and most only
  from 2018–2021. A city's 11-year mean is the mean of its *annual* means, so new cities are not ranked on 2015's
  dirtier air. Cities with fewer than 5 years of data (157, e.g. Byrnihat, Darbhanga) are not ranked at all; some of
  them are very polluted, so the ranking says nothing about them.
* **Sensor gaps and quirks.** Values are pre-clipped by the CPCB portal to 0.01–1000 µg/m³. Stuck sensors are
  removed (≥ 6 identical hours), and only gaps up to 3 hours are interpolated. Days with < 16 valid hours are not used.
  Some series have odd jumps that look like instrument or siting changes (e.g. Chennai PM10 +360 % during
  Lockdown 1); medians are used across cities so single odd stations do not drive the results.
* **Time zone.** The CPCB archive labels its timestamps UTC, but they are Indian time. This was detected with a lag
  check against Kaggle and fixed (PROGRESS.md #12).
* **Noise is area-level and monthly.** There are only 70 stations in 7 cities, monthly Leq, and the data ends in 2018.
  Noise cannot be joined to hourly air quality, and single loud nights (Diwali) are averaged away.
* **Weather is one grid point per city** (Open-Meteo reanalysis), not at the station.
* **Fires:** MODIS sees only fires burning during its two daily passes; later-in-the-day burning is missed.
* **Correlation ≠ causation.** The lockdown and Diwali comparisons control for season by comparing the same dates;
  the weather and fire results are associations.
* **Rebuild caveat (this run).** Because the laptop ran out of disk, some intermediate tables were deleted after use.
  A from-scratch rebuild must re-download the CPCB raw files and re-run 01–03 with `RESUME = False` (see PROGRESS.md).
