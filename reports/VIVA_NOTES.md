# VIVA NOTES — Urban Air & Noise Analytics for Indian Cities

Plain-language explanations of every design decision, with the questions an examiner is likely to ask.
Numbers marked ⟨…⟩ are filled from the actual run (see `reports/findings.json` and `reports/data_quality_report.md`).

---

## 0. The project in one minute

We collected **all freely available real data** on air quality (CPCB, Kaggle, OpenAQ), noise (CPCB via Kaggle),
weather (Open-Meteo), crop fires (NASA FIRMS) and the calendar (festivals, COVID lockdown) for Indian cities from
2015 to 2025. The biggest source alone has **139 million** 15-minute readings. A PySpark pipeline running in Docker
ingests, cleans, joins and aggregates it, answers nine research questions (worst cities and hours, Diwali, lockdown,
weather, stubble burning, noise, clustering, prediction, Bengaluru), and stores the **results** in MongoDB.

Pipeline: `download → 01 ingest → 02 clean → 03 join/enrich → 04 aggregate → 05–07 analysis → 08 benchmark → 09 findings → 10 MongoDB queries`.

---

## 1. The 5 V's of big data, applied to this project

| V | What it means | In this project |
|---|---|---|
| **Volume** | too much data for one machine's RAM / one program | 139 M raw 15-min rows (3.8 GB compressed Parquet, ~25 GB as CSV), 35 M station-hours after resampling; pandas runs out of memory on the full table (see benchmark) |
| **Velocity** | data keeps arriving | CPCB publishes every 15 min from ~550 stations; FIRMS daily; the scripts are incremental (skip what exists) so they can be re-run to add new data |
| **Variety** | different formats and shapes | Parquet (CPCB), gzipped wide CSV (AQI: 24 hour columns), CSV (Kaggle, FIRMS), 11,000 tiny gzip CSVs (OpenAQ), JSON API (Open-Meteo, OpenAQ), hand-made CSV (calendar); hourly vs monthly vs point (fires) data; UTC vs IST |
| **Veracity** | data quality / trust | negative concentrations, frozen sensors repeating a value for hours, gaps, NaN vs NULL, duplicate hours, three sources for the same station that must be reconciled, station names spelled differently |
| **Value** | useful insight | which cities/hours are worst, how big the Diwali spike is and how long it lasts, what the lockdown shows about traffic, whether Punjab fires reach Delhi, a next-day forecast better than "same as today", when Bengaluru residents should be outdoors |

---

## 2. Infrastructure

### Why Docker?
Docker packages software with all its dependencies into **containers**. Our `docker-compose.yml` starts two:
`spark` (Jupyter + PySpark + Java + Python 3.11) and `mongo` (MongoDB 7). Nothing except Docker is installed on Windows.

* **Reproducible:** every team member and the examiner gets the exact same versions with `docker compose up -d`.
* **No "works on my machine":** Spark needs Java, Hadoop libraries and matching Python versions — painful on Windows.
* **Isolation:** the project folder is *mounted* into the container (a volume), so data and notebooks survive restarts;
  MongoDB keeps its data in a *named volume*.
* The containers talk over Docker's internal network: Spark reaches MongoDB at `mongodb://mongo:27017` (the service name is the host name).

**Q: What is the difference between an image and a container?** An image is the read-only template (like a class);
a container is a running instance of it (like an object).

**Q: Why 4 GB driver memory if the laptop has 16 GB?** Docker Desktop gives its Linux VM 8 GB (half the laptop).
Spark gets half of that; the rest is for Python workers, MongoDB and the OS. Setting more would get the container killed.

### Why Spark and not pandas?
pandas loads the **whole table into RAM** in one process and uses one CPU core. Spark splits data into **partitions**,
processes them in parallel on all cores, and streams through data larger than memory (spilling to disk if needed).
Our benchmark (notebook 08) shows: ⟨benchmark result: pandas time/memory vs Spark at 100k/1M/10M/full⟩.
For small data pandas is *faster* (Spark has start-up and scheduling overhead) — Spark wins when data grows. The same
code also runs unchanged on a cluster of many machines (`master("local[*]")` → `master("yarn")`).

**Q: What is local mode?** Driver and executors run inside one JVM on one machine; `[*]` = use all cores as parallel
task slots. It is a real Spark engine, just with one machine.

### Lazy evaluation and actions
Spark operations are of two kinds:
* **Transformations** (`select`, `filter`, `groupBy`, `join`, `withColumn`) only *describe* the work; they build a plan (DAG).
* **Actions** (`count`, `show`, `collect`, `write`, `toPandas`) make Spark actually run the plan.

Because Spark sees the whole plan before running it, the **Catalyst optimiser** can push filters down to the file
reader, read only needed columns, combine steps and pick join strategies. In notebook 02 we call `count()` at a few
checkpoints to log rows removed per rule — each count is an action that triggers the work up to that point (that is
why we `persist()` the expensive intermediate result once).

**Q: What is a stage? a task?** A job (one action) is split into **stages** at every shuffle (data has to move between
partitions, e.g. for `groupBy`). Each stage runs one **task per partition**. Seen in the Spark UI at `localhost:4040`.

---

## 3. Storage

### Why Parquet?
* **Columnar:** values of one column are stored together, so a query reading 3 of 30 columns reads ~10 % of the file.
* **Compressed** (snappy) and **typed** (a number is stored as a number, not text) → our 139 M rows are 3.8 GB as
  Parquet vs ~25 GB as CSV.
* **Statistics in the footer** (min/max per block) let Spark skip blocks, and give row counts without reading data.
* Schema is stored with the data — no guessing types.

### Why partition by year and month?
Data is written in folders `year=2023/month=11/…`. A query with `WHERE year = 2023 AND month = 11` reads **only that
folder** — Spark skips the rest without opening it (**partition pruning**). Most of our questions are about time
periods (a Diwali week, a lockdown phase, a test year), so time is the natural partition key. Month is fine-grained
enough to prune well but not so fine that we get thousands of tiny files. Benchmark: ⟨pruned query time vs full CSV scan⟩.

**Q: Why not partition by station?** ~600 stations × 11 years would create far too many small files ("small-files
problem" — we hit it with OpenAQ: 11,000 tiny files took Spark 30+ minutes just to list).

### Why MongoDB for results and not the raw data?
Raw/clean data: tens of millions of uniform rows read **in bulk** by Spark → columnar files are ideal; a database would
add overhead and duplicate 4 GB. Results: small, **varied documents** (a cluster profile, a Diwali summary per
city-year, model metrics, predictions) that a dashboard or app looks up **by key** (city, station, year) → a document
database with indexes is ideal. MongoDB is schema-flexible, so each result type can have its own fields. Notebook 10
shows find/sort/aggregate queries and an index scan (`IXSCAN`).

---

## 4. Stage by stage

### 01 Ingest
**Does:** reads every raw file with an **explicit schema**, renames columns, writes Parquet to `data/staging/`.
**Why explicit schemas:** `inferSchema` makes Spark read the whole file once just to guess types (slow), and can guess
wrong (a column empty for months becomes `string`). **Why resample 15-min → hourly here:** all analysis is hourly;
doing it once shrinks 139 M rows to 35 M and saves disk; `n_obs` keeps how many 15-min readings formed each hour.
**Gotchas handled:** NaN vs NULL; UTC timestamps converted to IST; nanosecond timestamps; 24 hour-columns turned into rows
with `stack()`; the small-files problem.

**Q: Why IST everywhere?** "Rush hour" and "Diwali night" are local-time concepts. The session time zone is `Asia/Kolkata`.

**Q: Did you find any problem in the source data itself?** Yes — the best veracity story of the project. The CPCB
archive says its timestamps are UTC, but they are Indian local time. We noticed because (1) the same stations in the
Kaggle copy correlated only 0.79 with CPCB at the same hour but 0.986 when shifted 4–5 hours, and (2) ozone, which is
produced by sunlight, peaked at 7–8 pm in the CPCB data — impossible — but at 2–3 pm once corrected. Lesson: never
trust metadata blindly; test it against physics and against an independent source.

### 02 Clean
**Rules, in order** (counts per source in `data_quality_report.md`):
1. drop rows with no pollutant value; 2. drop duplicate (station, hour) rows;
3. **impossible values → NULL**: negative concentration; PM2.5 > 1000 µg/m³ except on Diwali night (18:00 on Diwali to
   06:00 next day), when firecrackers genuinely cause it;
4. **stuck sensor → NULL**: identical value for ≥ 6 consecutive hours;
5. **gaps**: insert empty hours inside gaps ≤ 3 h and fill them by **linear interpolation** within the station; longer
   gaps stay NULL and are marked (`gap_hours_before`).

**How outliers were defined:** by physical plausibility, not statistics. We did *not* use "3 standard deviations",
because pollution is naturally extremely skewed (winter smog and Diwali are real extremes we want to study).

**Why NULL the value and not delete the row?** One broken NO2 analyser should not delete the PM2.5 reading of the same hour.

**Why ≤ 3 h interpolation?** Pollution changes smoothly over a few hours, so a straight line is a good guess; over a day
it is not (inventing data = fabrication).

**How the stuck rule runs fast:** for each row Spark looks back 6 rows (window function); if they span exactly 6
consecutive hours and min = max, a stuck run ends there; then every row within the next 5 rows of such an end is
flagged. All windows share the same partitioning (station) and ordering (time), so the data is sorted **once**.

**Station ID mapping:** names differ only in punctuation (`"Secretariat, Amaravati - APPCB"` vs
`"Secretariat Amaravati APPCB"`), so we compare lower-case letters+digits; leftovers are matched to the closest name
(Levenshtein edit distance) in the same city. ⟨match rates⟩.

### 03 Join & enrich
**Merging sources:** one row per (station, hour). If two sources have a value, priority **CPCB archive > Kaggle > OpenAQ**
(`min_by(value, priority)` per pollutant, NULL gets priority 99 so it never hides a real value). We first checked that
Kaggle and CPCB timestamps align by correlating PM2.5 at lags −3…+3 hours ⟨best lag, r⟩.

**What is a broadcast join and why?** A normal (sort-merge) join shuffles *both* tables over the network/disk by the
join key. If one side is tiny (stations ≈ 600 rows, calendar ≈ 230 rows, lockdown 5 rows, daily fires ≈ 4,000 rows),
Spark copies the small table to every task and joins locally — the 35 M-row table never moves. We force it with
`F.broadcast()`; Spark also does it automatically below `spark.sql.autoBroadcastJoinThreshold` (10 MB).

**Joins by grain:** weather by city + hour; noise by city + month (noise data is monthly and area-level); fires as a
daily count in a Punjab + Haryana box (upwind of Delhi in Oct–Nov).
**Features added:** hour, day of week, weekend, month, season (winter Dec–Feb, summer Mar–May, monsoon Jun–Sep,
post-monsoon Oct–Nov), holiday, festival name, days from Diwali, lockdown phase.

### 04 Aggregate
Spark SQL views: station × hour × day-of-week, city × month, city × year, national daily, plus station-day and city-day.
A day counts only with ≥ 16 of 24 hours (75 %, CPCB's own rule) so a day with only clean night hours does not look
good by accident. **Q: SQL or DataFrame API — which is faster?** Same: both compile to the same Catalyst plan (`explain()`).

### 05 Patterns & events (RQ 1–6, 9)
* **Worst cities / times:** ⟨top cities⟩. Daily curve: PM2.5 peaks at night/early morning because the **boundary layer**
  (the mixed layer of air near the ground) collapses after sunset and traps emissions; by afternoon the sun heats the
  ground, the layer grows to 1–3 km and dilutes pollution. Winter is worst for the same reason plus calm winds and
  biomass burning; monsoon rain washes particles out ("wet deposition").
* **Diwali:** ⟨median jump, recovery⟩.
* **Lockdown:** compared with the *same calendar dates* in 2018–2019 to remove the seasonal effect. **NO2 fell most**
  because it comes from vehicle engines and lasts only hours, so it tracks traffic immediately. PM2.5 fell less because
  much of it is regional/secondary (formed in the air over days from gases) and from sources that did not stop
  (cooking fires, dust, power plants). **O3 often rose:** less NO to destroy ozone (NO + O3 → NO2, "titration").
* **Weather:** Spearman correlations ⟨…⟩. Correlation is not causation: winter combines cold, calm and a low boundary layer.
* **Stubble burning:** fires in Punjab/Haryana vs Delhi PM2.5 at lags 0–3 days ⟨best lag⟩ — smoke takes 1–2 days to
  travel ~300 km with the north-westerly winds.
* **Noise:** CPCB limits (day/night dB(A)): industrial 75/70, commercial 65/55, residential 55/45, silence 50/40 ⟨exceedance⟩.

### 06 Clustering
**Features per station:** the *shape* of its daily PM2.5 curve (24 values divided by the station mean), NO2 shape in
3-hour blocks, seasonal amplitude, winter/monsoon ratio, log mean of 6 pollutants, PM2.5/PM10 ratio. Standardised so
no unit dominates; missing pollutants filled with the median.
**How K was chosen:** ran K = 2…10; **elbow** (where adding clusters stops reducing the within-cluster sum of squares
much) and **silhouette** (−1…1: how much closer a station is to its own cluster than to the nearest other). Picked the
best silhouette for K ≥ 3 ⟨K, silhouette⟩ — K = 2 usually just splits clean vs dirty.
**What each cluster means:** ⟨cluster table⟩.

**Q: Why K-Means?** Simple, scalable (Spark MLlib), and the features are numeric and standardised. Limitations: assumes
round clusters of similar size; result depends on K and the random start (fixed `seed=42`).

### 07 Prediction
Target: tomorrow's daily mean PM2.5 at a station. Features: lags (today, 1, 2, 3, 7 days ago), rolling means (3, 7, 14
days), other pollutants today, today's weather, fires today/yesterday, target-day calendar.
**Models:** GBTRegressor (boosting: many small trees, each fixing the errors of the previous ones) and RandomForest
(many deep trees on random subsets, averaged). **Baseline:** "tomorrow = today".
**Why split by time:** consecutive days are highly correlated. A random split puts 14 March in training and 15 March in
testing — the model "peeks" at the answer through its neighbours and looks unrealistically good. Real forecasting
never has future data, so we train on ≤ 2022 and test on 2023 onward.
**Metrics:** MAE (average absolute error, in µg/m³ — easy to explain) and RMSE (punishes big misses more) ⟨results⟩.

### 08 Benchmark
Same city × hour aggregation with pandas and PySpark at 100 k, 1 M, 10 M and all rows; time + peak memory. pandas runs
in a child process killed above 3.5 GB so an out-of-memory crash is *recorded* instead of killing the container.
Partition pruning: one month from partitioned Parquet vs a full CSV scan ⟨numbers⟩.

---

## 5. Quick-fire questions

* **What is an RDD vs DataFrame?** RDD = low-level distributed collection of objects; DataFrame = distributed table
  with a schema, optimised by Catalyst. We use DataFrames.
* **What is a shuffle?** Moving rows between partitions so equal keys meet (groupBy, join, window by key). Expensive:
  disk + network. Fewer shuffles = faster.
* **Why `spark.sql.shuffle.partitions = 32`?** The default 200 creates many tiny tasks on one laptop; 32 ≈ 4 × cores.
* **What does `cache()/persist()` do?** Keeps a computed DataFrame in memory (or disk) so later actions reuse it instead of recomputing.
* **Why `toPandas()` only on small tables?** It copies everything to the driver's memory.
* **What is a window function?** A calculation over neighbouring rows (lag, rolling mean) without collapsing rows like `groupBy` does.
* **Why is CPCB the priority source?** Official network, most complete, 2015–2025, raw 15-min resolution.
* **Limitations?** Station coverage is uneven (many in Delhi, few in small cities); sensors have gaps; noise is monthly
  and only for 7 cities up to 2018; weather is one grid point per city; FIRMS misses fires under cloud and small fires;
  correlation ≠ causation.
