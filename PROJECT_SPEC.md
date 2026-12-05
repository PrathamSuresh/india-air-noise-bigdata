# PROJECT_SPEC — Urban Air & Noise Analytics for Indian Cities (Big Data Analytics project)

> Instructions for Claude Code. Read this whole file before writing any code.
> Build the project **stage by stage**. After each stage, run the code, check the output
> (row counts, nulls, sample rows, one sanity chart), and fix problems before moving on.

## 1. Goal

Build a complete PySpark big-data pipeline that collects **all freely available real data** on
air quality, noise, weather, fires and calendar events for Indian cities, then cleans, joins,
aggregates and analyses it. It must answer the research questions in Section 6.

Course: Big Data Analytics, B.M.S. College of Engineering, Bengaluru (Dept. of CSE – Data Science).
Team of 3. Timeline: 1 week. The team must be able to **explain every step in a viva**.

## 2. Hard constraints

- **Language:** Python 3.11 + PySpark (Spark local mode, `master("local[*]")`).
- **Machine and Docker:** Windows laptop with Docker Desktop (WSL 2) and VS Code. **Nothing else is installed on Windows.**
  Everything runs in containers defined in `docker-compose.yml`:
  - `spark`: a Jupyter + PySpark image (e.g. `quay.io/jupyter/pyspark-notebook`). Add a `Dockerfile` on top of it
    only if extra Python packages are needed. Mount the project folder (including `data/`) into it as a volume,
    so data and notebooks survive container restarts. Expose Jupyter (8888) and the Spark UI (4040).
  - `mongo`: the official `mongo` image on port 27017, with a named volume for its data.
  - Before the first run, ask how much RAM the laptop has, and set `spark.driver.memory` to about half of it.
  - Explain in the README how to start everything (`docker compose up -d`) and how to attach VS Code to the
    Spark container (Dev Containers → "Attach to Running Container").
- **Database: MongoDB** (required by the course). The Spark container reaches it at `mongodb://mongo:27017`, using
  the MongoDB Spark connector or `pymongo`. Raw and cleaned data stay as Parquet files. Write the **results** to MongoDB:
  station profiles, cluster labels, city and festival findings, predictions and benchmark numbers.
  Add notebook `10_mongodb_queries.ipynb` with example MongoDB queries on these results for the viva.
- **Date range:** all available data, from 2015 to the latest each source has. Keep start and end dates in `config.yaml`.
- **API keys** (Kaggle, OpenAQ, NASA FIRMS) go in a `.env` file that is gitignored and passed into the Spark container.
- **Storage format:** raw files as downloaded; everything after cleaning is stored as **Parquet, partitioned**
  (observations by `year` and `month`).
- **No data in git.** Add `data/` to `.gitignore`. Data must be reproducible by running the download scripts.
- **Real data only.** Do not generate synthetic data. If a source fails, log it and continue with the others.
- Each notebook starts with a markdown cell: what this stage does, its inputs, its outputs, and why (viva prep).

## 3. Repository layout

```
india-air-noise-bigdata/
├── README.md                  # project summary, key charts, findings, how to run
├── docker-compose.yml         # spark (Jupyter + PySpark) and mongo containers
├── Dockerfile                 # only if extra packages are needed on top of the Spark image
├── requirements.txt
├── .env                       # API keys, gitignored
├── .gitignore                 # data/, .env, __pycache__/, *.parquet, spark-warehouse/
├── config.yaml                # paths, date ranges, city list, API keys read from env vars
├── src/
│   ├── download/              # one script per source (idempotent, resumable, logs sizes)
│   ├── spark_session.py       # shared SparkSession builder
│   └── utils.py
├── notebooks/
│   ├── 01_ingest.ipynb
│   ├── 02_clean.ipynb
│   ├── 03_join_enrich.ipynb
│   ├── 04_aggregate.ipynb
│   ├── 05_patterns_events.ipynb
│   ├── 06_clustering.ipynb
│   ├── 07_prediction.ipynb
│   ├── 08_benchmark.ipynb
│   ├── 09_findings.ipynb       # final charts used in README/report
│   └── 10_mongodb_queries.ipynb  # example MongoDB queries on stored results
├── reports/
│   ├── figures/                # PNGs exported for README and report
│   ├── data_quality_report.md  # rows in/out per stage, nulls, dropped values, per source
│   └── VIVA_NOTES.md           # design decisions explained simply (see Section 9)
└── data/                       # gitignored
    ├── raw/<source>/
    ├── staging/
    └── processed/
```

## 4. Data sources — collect ALL of these

Each source has its own download script in `src/download/`. Scripts skip files that already
exist, retry on failure, and print the final size and row count.

| # | Source | What | How to get it |
|---|--------|------|---------------|
| 1 | **CPCB hourly AQI (community archive)** | Hourly AQI for ~550 CPCB stations across India | `https://github.com/Vonter/india-cpcb-aqi/raw/refs/heads/main/data/cpcb-aqi.csv.gz`. Data dictionary: `DATA.md` in that repo. Inspect the date range and columns first. |
| 2 | **Kaggle: Air Quality Data in India (2015–2020)** by rohanrao | `station_hour.csv`, `station_day.csv`, `city_hour.csv`, `city_day.csv`, `stations.csv` (PM2.5, PM10, NO, NO2, NOx, NH3, CO, SO2, O3, Benzene, Toluene, Xylene, AQI) | Kaggle API: `kaggle datasets download -d rohanrao/air-quality-data-in-india`. Needs `~/.kaggle/kaggle.json`; if missing, stop and ask the user. |
| 3 | **Kaggle: Noise Monitoring Data in India** by rohanrao | CPCB noise-station readings (dB) for 7 metro cities | `kaggle datasets download -d rohanrao/noise-monitoring-data-in-india` |
| 4 | **OpenAQ archive (AWS Open Data)** | Indian station measurements for years not covered above (aim for 2021 onward) | List Indian locations through the OpenAQ v3 API (free key in env var `OPENAQ_API_KEY`; if missing, ask the user), then `aws s3 cp --no-sign-request s3://openaq-data-archive/records/csv.gz/locationid=<id>/year=<yyyy> ... --recursive`, or boto3 with unsigned config. Start with stations in the focus cities. |
| 5 | **Open-Meteo Historical Weather API** | Hourly temperature, humidity, precipitation, wind speed and direction, boundary-layer height if available | `https://archive-api.open-meteo.com/v1/archive` (no key). One call per city per year; store as Parquet. |
| 6 | **NASA FIRMS fire archive** | Active-fire detections (MODIS/VIIRS) over India, for the stubble-burning effect on North Indian cities | FIRMS archive download for country = India (free `FIRMS_MAP_KEY` env var; if missing, ask the user). Keep lat, lon, acq_date, acq_time, frp, confidence. |
| 7 | **Calendar: holidays & festivals** | Diwali, Holi, Ganesh Chaturthi, Dussehra, New Year's Eve, national holidays | Python `holidays` package (country `IN`) plus a hand-checked CSV of Diwali dates per year. Store as `data/raw/calendar/events.csv`. |
| 8 | **Calendar: COVID-19 lockdown phases** | Policy periods for the natural experiment | Hand-written CSV: Lockdown 1 = 2020-03-25→04-14, LD2 = 04-15→05-03, LD3 = 05-04→05-17, LD4 = 05-18→05-31, Unlock 1 from 2020-06-01. |
| 9 | **Station metadata** | Station ID, name, city, state, lat/lon, type if available | From sources 1, 2 and 4. Build one unified `stations` dimension table and map IDs across sources. |

**Focus cities:** Delhi, Mumbai, Bengaluru, Chennai, Kolkata, Hyderabad, Lucknow (these 7 have noise stations).
Use all cities for air quality, but give the focus cities the deepest analysis. **Bengaluru** is
the home city and gets its own section in the findings.

## 5. Pipeline stages

1. **Ingest (`01`)**: read every raw source with an explicit schema (no `inferSchema` on the big files).
   Write to `staging/<source>/` as Parquet. Record raw row counts.
2. **Clean (`02`)**:
   - Standardise station IDs, city names (e.g. "Bangalore" → "Bengaluru") and timestamps (all IST, hourly).
   - Remove physically impossible values: negative concentrations, and PM2.5 above 1000 µg/m³ unless it is a Diwali night.
     Remove sensor "stuck" runs (same value for 6+ hours) and duplicates.
   - Mark gaps. Fill short gaps (≤3 h) by interpolation within a station; leave longer gaps as null.
   - Log rows dropped per rule per source into `reports/data_quality_report.md`.
3. **Join & enrich (`03`)**:
   - Combine all air-quality sources into one `observations` table (station, timestamp, pollutant columns, source).
     Where sources overlap, keep one value with a clear priority rule.
   - **Broadcast-join** the small tables (stations, calendar, lockdown).
   - Join weather by city and hour.
   - Join noise by city and date (noise is at area level, so join at city/day level).
   - Fires: count FIRMS detections within a radius or bounding box upwind of Delhi/NCR per day (Punjab + Haryana box is fine).
   - Add features: hour, day of week, month, season, is_holiday, festival name, days to/from Diwali, lockdown phase.
   - Write `processed/observations_enriched/`, partitioned by year and month.
4. **Aggregate (`04`)**: Spark SQL views for station×hour×day-of-week, city×month, city×year and
   national daily means. Save each as Parquet.

## 6. Research questions (analysis notebooks `05`–`07`)

1. **Where and when is air worst?** City rankings, daily (hourly) curves, seasonal curves, and long-term trend per city.
2. **Diwali effect:** PM2.5, PM10 and noise in the 7 days before vs the 7 days after Diwali, every year and city.
   Report the peak jump and how many days recovery takes.
3. **Lockdown natural experiment:** same weeks in 2020 vs the 2018–2019 average, per city and pollutant.
   NO2 is expected to drop the most (traffic); explain why.
4. **Weather effect:** how rain, wind speed and temperature relate to PM2.5 (correlations, plus binned charts).
5. **Stubble burning:** relate daily fire counts in Punjab/Haryana to Delhi PM2.5, with a lag analysis of 0–3 days.
6. **Noise:** day vs night noise per city, comparison with CPCB limits, and festival spikes.
7. **Clustering (`06`)**: K-Means (Spark MLlib) on station profiles: mean daily curve, seasonal amplitude,
   pollutant mix. Choose K with the elbow and silhouette methods. Name the clusters (e.g. "traffic hotspot",
   "industrial", "clean residential"). Plot the clusters on a map (folium or plotly).
8. **Prediction (`07`)**: forecast next-day mean PM2.5 per station. Features: lags, rolling means, weather, calendar, fires.
   Use Spark MLlib GBTRegressor or RandomForest. Split by time (train ≤ 2022, test after); never split randomly.
   Compare with a naive "same as yesterday" baseline. Report MAE and RMSE.
9. **Bengaluru section:** best and worst hours and areas to be outdoors, as a station × hour heatmap.

## 7. Benchmark (`08`): proof that this is a big data problem

- Run the same aggregation (e.g. city×hour mean PM2.5) at 100k, 1M, 10M rows and the full dataset, using
  **Pandas vs PySpark**. Record wall time and peak memory. If Pandas crashes or runs out of memory, record that.
- Show partition pruning: query one month on the partitioned Parquet vs a full CSV scan.
- Plot both comparisons. Note where the Spark UI (`http://localhost:4040`) shows jobs and stages; include screenshot instructions.

## 8. README.md

Include: a one-paragraph summary; a dataset table (source, rows, size, years); a pipeline diagram (mermaid);
the 4–6 best charts with a one-line finding each; benchmark results; how to reproduce (setup, env vars,
download, run notebooks in order); and limitations (station coverage, sensor gaps, noise at area level only).

## 9. VIVA_NOTES.md (very important)

Write it in plain language for students. For each stage explain: what it does, why it is done that way,
and the likely examiner questions with short answers. Cover at least: why Spark and not Pandas; why Parquet; what Docker does and why it was used; why MongoDB stores the results and not the raw data;
why partition by year/month; what a broadcast join is and why it was used; lazy evaluation and actions;
how outliers were defined; why the train/test split is by time; how K was chosen; what each cluster means;
the 5 V's of big data applied to this project.

## 10. Working rules for Claude Code

- Build in order: docker-compose.yml (start it and check that Spark and MongoDB both work) → downloads → 01 → 02 → … → 10 → README → VIVA_NOTES. Do not skip ahead.
- After each stage, print: row count, schema, null % per column, 5 sample rows. Save one sanity chart.
- If a download needs a key or token the user hasn't provided, stop and ask, with exact steps for getting it.
- If memory errors occur: process year by year, raise shuffle partitions sensibly, and avoid `.toPandas()` on big frames.
- Keep code readable: short functions, clear names, comments that explain *why*.
- At the end, give a summary: total rows per source, total size on disk, findings, and anything that failed.
