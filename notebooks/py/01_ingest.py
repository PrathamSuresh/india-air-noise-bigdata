# ---
# jupyter:
#   jupytext:
#     text_representation:
#       extension: .py
#       format_name: percent
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# %% [markdown]
# # 01 · Ingest — raw files → staging Parquet
#
# **What this stage does.** Reads every raw source exactly as downloaded, with an **explicit schema**
# (no `inferSchema`), renames columns to short snake_case names and writes each source to
# `data/staging/<source>/` as Parquet. It also records the raw row counts for the data-quality report.
#
# | Input (`data/raw/…`) | Output (`data/staging/…`) |
# |---|---|
# | `cpcb/air_quality_15min/*.parquet` – 15-min pollutant readings, ~550 stations, 2015–2025 | `cpcb_hourly/` (year, month partitions) + `cpcb_stations/` |
# | `cpcb/cpcb-aqi.csv.gz` – hourly AQI, wide (24 hour columns) | `cpcb_aqi/` (long: station, timestamp, aqi) |
# | `kaggle_air/*.csv` – rohanrao, 2015–2020 | `kaggle_station_hour/`, `kaggle_station_day/`, `kaggle_city_day/`, `kaggle_city_hour/`, `kaggle_stations/` |
# | `kaggle_noise/*.csv` – monthly day/night noise | `noise_station_month/`, `noise_stations/` |
# | `openaq/…/*.csv.gz` – non-CPCB monitors 2021+ | `openaq_long/`, `openaq_locations/` |
# | `open_meteo/…` – hourly weather per focus city | `weather_hourly/` |
# | `firms/…/*.csv` – MODIS fire detections over India | `firms/` |
# | `calendar/*.csv` | `events/`, `lockdown/` |
#
# **Why.**
# * *Explicit schemas*: `inferSchema` reads the whole file once just to guess types (slow on big data) and can guess
#   wrong (a column that is empty for months becomes `string`). A schema is also documentation.
# * *15-min → hourly here*: the CPCB archive has 139 M 15-minute rows. Every later stage works hourly (the spec asks
#   for hourly IST timestamps), and the laptop has ~14 GB free disk, so we average to hourly once, here, and keep the
#   number of 15-min readings per hour (`n_obs`) so data completeness is not lost.
# * *Parquet*: columnar + compressed, so later stages read only the columns they need.

# %%
import json
import shutil
import time

import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from src.spark_session import get_spark
from src.utils import (dir_size, human_size, load_config, path, record_dq, render_dq_report,
                       save_fig, show_stage_summary)

spark = get_spark("01_ingest")
cfg = load_config()
RAW, STG = path("raw"), path("staging")
raw_counts = {}   # source -> rows read from raw files
print("Spark", spark.version, "| driver memory", spark.conf.get("spark.driver.memory"))


def write(df, name, partition_by=None, mode="overwrite"):
    w = df.write.mode(mode)
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.parquet(str(STG / name))


# %% [markdown]
# ## 1 · CPCB 15-minute pollutant archive (the biggest source)
# Columns in the raw files have units in their names, e.g. `PM2.5 (µg/m³)`. We map them to short names.
# Missing values are stored as **NaN** (a float "not a number"), not SQL NULL. Spark's `avg()` skips NULLs
# but a single NaN would make the whole average NaN, so NaN → NULL before averaging.
#
# **Time zone trap.** The archive's data dictionary says `Timestamp` is UTC, and the Parquet column is tagged UTC.
# It is not: the values are Indian wall-clock times. Proof (notebook 03): treated as UTC, ozone — made by sunlight —
# would peak at 19–20 h IST and PM2.5 would correlate best with the Kaggle copy of the same stations at a 4–5 h
# shift; treated as IST, ozone peaks at 14–15 h and the shift is ~0. So `to_utc_timestamp(ts, "Asia/Kolkata")`
# re-reads the wall-clock value as IST.
#
# *Note for this run:* the hourly table in `staging/cpcb_hourly` was first built with the UTC assumption; the raw
# files were then deleted for disk space, so it was corrected once with `src/fix_cpcb_timezone.py` (shift −5 h,
# i.e. each hour is centred on its label, ±30 min). Re-running this cell on re-downloaded raw files
# (`REBUILD_CPCB = True`) gives exact hour boundaries.

# %%
CPCB_COLS = {  # raw name -> our name
    "PM2.5 (µg/m³)": "pm25", "PM10 (µg/m³)": "pm10", "NO (µg/m³)": "no", "NO2 (µg/m³)": "no2",
    "NOx (ppb)": "nox", "NH3 (µg/m³)": "nh3", "SO2 (µg/m³)": "so2", "CO (mg/m³)": "co",
    "Ozone (µg/m³)": "o3", "Benzene (µg/m³)": "benzene", "Toluene (µg/m³)": "toluene",
    "Xylene (µg/m³)": "xylene", "AT (°C)": "temp_c", "RH (%)": "rh", "WS (m/s)": "ws",
    "WD (deg)": "wd", "RF (mm)": "rf",
}
cpcb_schema = T.StructType(
    [T.StructField(c, T.StringType()) for c in ["Station ID", "State", "City", "Station Name"]]
    + [T.StructField("Timestamp", T.TimestampType())]
    + [T.StructField(c, T.DoubleType()) for c in CPCB_COLS]
)
MEASURES = list(CPCB_COLS.values())

# The 15-min -> hourly conversion takes ~15 min. Set REBUILD_CPCB = True to redo it; otherwise an existing complete
# output (_SUCCESS marker written by Spark after the last year) is reused and only the raw rows are recounted.
REBUILD_CPCB = False
station_meta = []
cpcb_raw_rows = 0
# Start clean, then APPEND one year at a time. Why append: UTC->IST moves the first 5.5 h of 1 January into
# the previous year's file, so two input files write into the same year=Y/month=1 folder. Overwriting
# per year would delete those hours; appending keeps both pieces.
t0 = time.time()
cpcb_done = (STG / "cpcb_hourly" / "_SUCCESS").exists() and (STG / "cpcb_stations" / "_SUCCESS").exists()
if REBUILD_CPCB or not cpcb_done:
    shutil.rmtree(STG / "cpcb_hourly", ignore_errors=True)
for year in cfg["sources"]["cpcb_15min_years"]:
    f = RAW / "cpcb" / "air_quality_15min" / f"cpcb-air-quality-{year}.parquet"
    if not f.exists():
        print("missing", f.name); continue
    raw = spark.read.schema(cpcb_schema).parquet(str(f))
    n = raw.count()                      # parquet count comes from file footers: cheap
    cpcb_raw_rows += n
    if cpcb_done and not REBUILD_CPCB:
        print(f"{year}: {n:,} 15-min rows (hourly output already built)")
        continue
    df = raw.select(
        F.col("Station ID").alias("station_id"),
        # wall-clock IST mislabelled as UTC -> real instant, then bucket 15-min readings into their hour
        F.date_trunc("hour", F.to_utc_timestamp("Timestamp", "Asia/Kolkata")).alias("ts"),
        # backticks: a dot in "PM2.5" would otherwise be read as struct-field access
        *[F.when(F.isnan(F.col(f"`{k}`")), None).otherwise(F.col(f"`{k}`")).alias(v) for k, v in CPCB_COLS.items()],
    )
    hourly = (df.groupBy("station_id", "ts")
                .agg(F.count(F.lit(1)).alias("n_obs"), *[F.avg(m).alias(m) for m in MEASURES])
                .withColumn("year", F.year("ts")).withColumn("month", F.month("ts")))
    write(hourly.repartition("year", "month"), "cpcb_hourly", ["year", "month"], mode="append")
    station_meta.append(raw.select(F.col("Station ID").alias("station_id"), F.col("State").alias("state"),
                                   F.col("City").alias("city"), F.col("Station Name").alias("station_name"))
                           .distinct().withColumn("year", F.lit(year)))
    print(f"{year}: {n:,} 15-min rows  ({time.time() - t0:.0f}s elapsed)")

# One row per station: name/city as in the latest year it reported, plus first/last year seen.
if station_meta:
    meta = station_meta[0]
    for m in station_meta[1:]:
        meta = meta.unionByName(m)
    w = Window.partitionBy("station_id").orderBy(F.desc("year"))
    cpcb_stations = (meta.withColumn("rn", F.row_number().over(w))
                     .join(meta.groupBy("station_id").agg(F.min("year").alias("first_year"), F.max("year").alias("last_year")),
                           "station_id")
                     .filter("rn = 1").drop("rn", "year"))
    write(cpcb_stations.coalesce(1), "cpcb_stations")
raw_counts["cpcb_15min"] = cpcb_raw_rows
print(f"CPCB 15-min raw rows: {cpcb_raw_rows:,}  in {time.time() - t0:.0f}s")

# %%
cpcb_hourly = spark.read.parquet(str(STG / "cpcb_hourly"))
n_cpcb_hourly, _ = show_stage_summary(cpcb_hourly, "staging/cpcb_hourly")
record_dq("01_ingest", "cpcb_15min", raw_rows=cpcb_raw_rows, staged_rows=n_cpcb_hourly,
          staged_unit="station-hour", staged_size=human_size(dir_size(STG / "cpcb_hourly")))
spark.read.parquet(str(STG / "cpcb_stations")).show(5, truncate=False)

# %% [markdown]
# ## 2 · CPCB hourly AQI (wide → long)
# The file has one row per station per day and 24 columns `00:00:00 … 23:00:00`.
# `stack()` turns the 24 columns into 24 rows, which is the shape every other table uses.

# %%
HOURS = [f"{h:02d}:00:00" for h in range(24)]
aqi_schema = T.StructType(
    [T.StructField(c, T.StringType()) for c in ["Station ID", "State", "City", "Station Name"]]
    + [T.StructField("Date", T.DateType())]
    + [T.StructField(h, T.IntegerType()) for h in HOURS]
)
aqi_raw = spark.read.csv(str(RAW / "cpcb" / "cpcb-aqi.csv.gz"), header=True, schema=aqi_schema)
raw_counts["cpcb_aqi"] = aqi_raw.count()
stack_expr = "stack(24, " + ", ".join(f"{h}, `{c}`" for h, c in enumerate(HOURS)) + ") AS (hour, aqi)"
cpcb_aqi = (aqi_raw.select(F.col("Station ID").alias("station_id"), F.col("Date").alias("date"), F.expr(stack_expr))
            .filter(F.col("aqi").isNotNull())
            # Date + hour are local (IST) wall-clock times; the session time zone is IST.
            .withColumn("ts", F.to_timestamp(F.format_string("%s %02d:00:00", F.col("date").cast("string"), "hour")))
            .withColumn("year", F.year("date"))
            .select("station_id", "ts", "aqi", "year"))
write(cpcb_aqi, "cpcb_aqi", ["year"])
cpcb_aqi = spark.read.parquet(str(STG / "cpcb_aqi"))
n, _ = show_stage_summary(cpcb_aqi, "staging/cpcb_aqi")
record_dq("01_ingest", "cpcb_aqi", raw_rows=raw_counts["cpcb_aqi"], raw_unit="station-day (24 cols)",
          staged_rows=n, staged_unit="station-hour")

# %% [markdown]
# ## 3 · Kaggle — Air Quality Data in India (rohanrao, 2015–2020)
# `Datetime` is local Indian time written as text, so it is parsed with the IST session time zone.

# %%
POLL = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3", "Benzene", "Toluene", "Xylene"]
RENAME = {"PM2.5": "pm25", "PM10": "pm10", "NO": "no", "NO2": "no2", "NOx": "nox", "NH3": "nh3", "CO": "co",
          "SO2": "so2", "O3": "o3", "Benzene": "benzene", "Toluene": "toluene", "Xylene": "xylene",
          "AQI": "aqi", "AQI_Bucket": "aqi_bucket", "StationId": "station_id", "City": "city"}


def kaggle_schema(key_cols, time_col):
    return T.StructType([T.StructField(c, T.StringType()) for c in key_cols]
                        + [T.StructField(time_col, T.StringType())]
                        + [T.StructField(p, T.DoubleType()) for p in POLL]
                        + [T.StructField("AQI", T.DoubleType()), T.StructField("AQI_Bucket", T.StringType())])


def read_kaggle(fname, key_cols, time_col):
    df = spark.read.csv(str(RAW / "kaggle_air" / fname), header=True, schema=kaggle_schema(key_cols, time_col))
    raw_counts[f"kaggle_{fname[:-4]}"] = df.count()
    for old, new in RENAME.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)
    return df


for fname, keys, tcol, hourly_file in [("station_hour.csv", ["StationId"], "Datetime", True),
                                       ("city_hour.csv", ["City"], "Datetime", True),
                                       ("station_day.csv", ["StationId"], "Date", False),
                                       ("city_day.csv", ["City"], "Date", False)]:
    df = read_kaggle(fname, keys, tcol)
    if hourly_file:
        df = df.withColumn("ts", F.to_timestamp(tcol, "yyyy-MM-dd HH:mm:ss")).drop(tcol)
        df = df.withColumn("year", F.year("ts")).withColumn("month", F.month("ts"))
        write(df.repartition("year"), f"kaggle_{fname[:-4]}", ["year", "month"])
    else:
        df = df.withColumn("date", F.to_date(tcol)).drop(tcol)
        write(df.coalesce(1), f"kaggle_{fname[:-4]}")
    staged = spark.read.parquet(str(STG / f"kaggle_{fname[:-4]}"))
    n, _ = show_stage_summary(staged, f"staging/kaggle_{fname[:-4]}", n=3)
    record_dq("01_ingest", f"kaggle_{fname[:-4]}", raw_rows=raw_counts[f"kaggle_{fname[:-4]}"], staged_rows=n)

st_schema = T.StructType([T.StructField(c, T.StringType()) for c in ["StationId", "StationName", "City", "State", "Status"]])
k_st = (spark.read.csv(str(RAW / "kaggle_air" / "stations.csv"), header=True, schema=st_schema)
        .toDF("station_id", "station_name", "city", "state", "status"))
raw_counts["kaggle_stations"] = k_st.count()
write(k_st.coalesce(1), "kaggle_stations")
record_dq("01_ingest", "kaggle_stations", raw_rows=raw_counts["kaggle_stations"], staged_rows=raw_counts["kaggle_stations"])
k_st.show(5, truncate=False)

# %% [markdown]
# ## 4 · Kaggle — Noise Monitoring Data in India
# Readings are **monthly** Leq (equivalent continuous sound level, dB(A)) for day (06–22 h) and night (22–06 h),
# with the CPCB limit for the station's zone type (silence / residential / commercial / industrial).

# %%
noise_schema = T.StructType([T.StructField("Station", T.StringType()), T.StructField("Year", T.IntegerType()),
                             T.StructField("Month", T.IntegerType()), T.StructField("Day", T.DoubleType()),
                             T.StructField("Night", T.DoubleType()), T.StructField("DayLimit", T.DoubleType()),
                             T.StructField("NightLimit", T.DoubleType())])
noise = (spark.read.csv(str(RAW / "kaggle_noise" / "station_month.csv"), header=True, schema=noise_schema)
         .toDF("station_id", "year", "month", "day_db", "night_db", "day_limit_db", "night_limit_db"))
raw_counts["noise_station_month"] = noise.count()
write(noise.coalesce(1), "noise_station_month")
nst_schema = T.StructType([T.StructField(c, T.StringType()) for c in ["Station", "Name", "City", "State", "Type"]])
noise_st = (spark.read.csv(str(RAW / "kaggle_noise" / "stations.csv"), header=True, schema=nst_schema)
            .toDF("station_id", "station_name", "city", "state", "zone_type"))
raw_counts["noise_stations"] = noise_st.count()
write(noise_st.coalesce(1), "noise_stations")
n, _ = show_stage_summary(noise, "staging/noise_station_month")
record_dq("01_ingest", "noise_station_month", raw_rows=raw_counts["noise_station_month"], staged_rows=n)
record_dq("01_ingest", "noise_stations", raw_rows=raw_counts["noise_stations"], staged_rows=raw_counts["noise_stations"])
noise_st.show(5, truncate=False)

# %% [markdown]
# ## 5 · OpenAQ archive (non-CPCB reference monitors, 2021+)
# Long format: one row per sensor reading (`parameter`, `value`, `units`). Kept long here; `02_clean` pivots it.

# %%
# **Small-files problem.** OpenAQ stores one tiny gzip file per location per day: ~11,000 files of ~500 bytes.
# Spark plans one task per file and, on a Windows bind mount, Hadoop's local file listing checks every file
# separately — our first attempt sat for 30 minutes just listing files. Fix: consolidate the daily files into **one
# Parquet file per location** with pyarrow (raw files stay untouched), then let Spark read 24 files instead of 11,000.
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as papq
from concurrent.futures import ThreadPoolExecutor

oaq_dir = RAW / "openaq"
consolidated = STG / "openaq_consolidated"
loc_dirs = sorted(oaq_dir.glob("locationid=*"))
if loc_dirs:
    consolidated.mkdir(parents=True, exist_ok=True)
    oaq_arrow_schema = pa.schema([("location_id", pa.int64()), ("sensors_id", pa.int64()), ("location", pa.string()),
                                  ("datetime", pa.string()), ("lat", pa.float64()), ("lon", pa.float64()),
                                  ("parameter", pa.string()), ("units", pa.string()), ("value", pa.float64())])
    conv = pacsv.ConvertOptions(column_types=oaq_arrow_schema)
    n_files = 0
    for d in loc_dirs:
        out = consolidated / f"{d.name}.parquet"
        files = sorted(d.rglob("*.csv.gz"))
        n_files += len(files)
        if out.exists():
            continue
        with ThreadPoolExecutor(16) as ex:
            tables = list(ex.map(lambda f: pacsv.read_csv(f, convert_options=conv).select(oaq_arrow_schema.names), files))
        papq.write_table(pa.concat_tables(tables).cast(oaq_arrow_schema), out)
    print(f"consolidated {n_files:,} daily files from {len(loc_dirs)} locations into {len(list(consolidated.glob('*.parquet')))} Parquet files")
    oaq = spark.read.parquet(str(consolidated))
    oaq = (oaq.withColumn("ts", F.to_timestamp("datetime"))   # ISO text with +05:30 offset -> instant
              .drop("datetime").withColumn("year", F.year("ts")))
    raw_counts["openaq"] = oaq.count()
    write(oaq.repartition("year"), "openaq_long", ["year"])
    n, _ = show_stage_summary(spark.read.parquet(str(STG / "openaq_long")), "staging/openaq_long")
    record_dq("01_ingest", "openaq", raw_files=n_files, raw_rows=raw_counts["openaq"], staged_rows=n,
              staged_unit="sensor-reading")
else:
    print("OpenAQ raw data not found - skipped (see PROGRESS.md)")

loc_schema = T.StructType([T.StructField("location_id", T.LongType()), T.StructField("name", T.StringType()),
                           T.StructField("locality", T.StringType()), T.StructField("lat", T.DoubleType()),
                           T.StructField("lon", T.DoubleType()), T.StructField("provider", T.StringType()),
                           T.StructField("is_monitor", T.BooleanType()), T.StructField("first", T.StringType()),
                           T.StructField("last", T.StringType()), T.StructField("parameters", T.StringType()),
                           T.StructField("city", T.StringType())])
oaq_loc = spark.read.csv(str(oaq_dir / "locations_india.csv"), header=True, schema=loc_schema, multiLine=True, escape='"')
raw_counts["openaq_locations"] = oaq_loc.count()
write(oaq_loc.coalesce(1), "openaq_locations")
record_dq("01_ingest", "openaq_locations", raw_rows=raw_counts["openaq_locations"], staged_rows=raw_counts["openaq_locations"])
oaq_loc.show(5, truncate=False)

# %% [markdown]
# ## 6 · Open-Meteo hourly weather (7 focus cities)
# Requested from the API already in IST wall-clock time (see the conversion note in the code).

# %%
# Humidity and wind direction arrive as whole numbers (int64); the schema must match the file, then we cast.
INT_VARS = {"relative_humidity_2m", "wind_direction_10m"}
# pandas wrote `time` as a NANOSECOND timestamp without time zone. Spark timestamps are microseconds, so we read
# it as a plain long (legacy.parquet.nanosAsLong) and convert: ns -> µs -> timestamp, then to_utc_timestamp(…, IST)
# says "this wall-clock time is Indian time".
spark.conf.set("spark.sql.legacy.parquet.nanosAsLong", "true")
wx_schema = T.StructType([T.StructField("city", T.StringType()), T.StructField("time", T.LongType())]
                         + [T.StructField(v, T.LongType() if v in INT_VARS else T.DoubleType())
                            for v in cfg["sources"]["open_meteo_hourly"]])
# recursiveFileLookup: the folder name `city=…` must not become a second `city` column
wx = spark.read.schema(wx_schema).option("recursiveFileLookup", "true").parquet(str(RAW / "open_meteo"))
for v in INT_VARS:
    wx = wx.withColumn(v, F.col(v).cast("double"))
wx = (wx.withColumn("ts", F.to_utc_timestamp(F.timestamp_micros((F.col("time") / 1000).cast("long")), "Asia/Kolkata"))
        .drop("time")
        .withColumnRenamed("temperature_2m", "temp_c").withColumnRenamed("relative_humidity_2m", "rh")
        .withColumnRenamed("precipitation", "precip_mm").withColumnRenamed("wind_speed_10m", "wind_kmh")
        .withColumnRenamed("wind_direction_10m", "wind_dir").withColumnRenamed("boundary_layer_height", "blh_m")
        .withColumn("year", F.year("ts")))
raw_counts["open_meteo"] = wx.count()
write(wx.repartition("year"), "weather_hourly", ["year"])
n, _ = show_stage_summary(spark.read.parquet(str(STG / "weather_hourly")), "staging/weather_hourly")
record_dq("01_ingest", "open_meteo", raw_rows=raw_counts["open_meteo"], staged_rows=n)

# %% [markdown]
# ## 7 · NASA FIRMS fire detections (MODIS)
# `acq_date` + `acq_time` (HHMM) are **UTC** satellite overpass times. We build a UTC timestamp, and the
# IST session zone gives us the local date used to join with air quality.

# %%
firms_schema = T.StructType([T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
                             T.StructField("acq_date", T.StringType()), T.StructField("acq_time", T.IntegerType()),
                             T.StructField("frp", T.DoubleType()), T.StructField("confidence", T.StringType()),
                             T.StructField("satellite", T.StringType()), T.StructField("daynight", T.StringType())])
firms_dir = RAW / "firms"
if any(firms_dir.rglob("*.csv")):
    fires = (spark.read.csv(str(firms_dir), header=True, schema=firms_schema, recursiveFileLookup=True)
             .withColumn("product", F.regexp_extract(F.input_file_name(), r"/(MODIS_[A-Z]+)/", 1))
             # append an explicit +0000 offset so the text is parsed as UTC, not as IST wall-clock time
             .withColumn("ts", F.to_timestamp(F.format_string("%s %04d+0000", "acq_date", "acq_time"),
                                              "yyyy-MM-dd HHmmZ"))
             .withColumn("date_ist", F.to_date("ts"))
             .withColumn("confidence", F.col("confidence").cast("int"))
             .withColumn("year", F.year("date_ist")))
    raw_counts["firms"] = fires.count()
    write(fires.repartition("year"), "firms", ["year"])
    n, _ = show_stage_summary(spark.read.parquet(str(STG / "firms")), "staging/firms")
    record_dq("01_ingest", "firms_modis", raw_rows=raw_counts["firms"], staged_rows=n)
else:
    print("FIRMS raw data not found - skipped")

# %% [markdown]
# ## 8 · Calendar: festivals/holidays and COVID-19 lockdown phases

# %%
ev = spark.read.csv(str(RAW / "calendar" / "events.csv"), header=True,
                    schema="date DATE, event STRING, event_type STRING")
ld = spark.read.csv(str(RAW / "calendar" / "lockdown_phases.csv"), header=True,
                    schema="phase STRING, start_date DATE, end_date DATE")
raw_counts["events"], raw_counts["lockdown"] = ev.count(), ld.count()
write(ev.coalesce(1), "events"); write(ld.coalesce(1), "lockdown")
record_dq("01_ingest", "calendar_events", raw_rows=raw_counts["events"], staged_rows=raw_counts["events"])
record_dq("01_ingest", "lockdown_phases", raw_rows=raw_counts["lockdown"], staged_rows=raw_counts["lockdown"])
ev.filter("event_type = 'festival'").show(8)
ld.show()

# %% [markdown]
# ## 9 · Summary and sanity chart

# %%
sizes = {d.name: dir_size(d) for d in sorted(STG.iterdir()) if d.is_dir()}
summary = pd.DataFrame({"raw_rows": pd.Series(raw_counts)})
print(summary.to_string())
print("\nstaging size per table:")
for k, v in sizes.items():
    print(f"  {k:<24} {human_size(v)}")
print("TOTAL staging", human_size(sum(sizes.values())))
(path("staging") / "_raw_counts.json").write_text(json.dumps(raw_counts, indent=2))

# Sanity chart: station-hours per year per air-quality source (shows where sources overlap)
per_year = []
for name, tbl in [("CPCB 15-min→hourly", "cpcb_hourly"), ("Kaggle station_hour", "kaggle_station_hour"),
                  ("CPCB AQI", "cpcb_aqi")]:
    pdf = spark.read.parquet(str(STG / tbl)).groupBy("year").count().toPandas()
    pdf["source"] = name
    per_year.append(pdf)
py = pd.concat(per_year).pivot(index="year", columns="source", values="count").sort_index()
py = py[(py.index >= 2015) & (py.index <= 2025)]
ax = (py / 1e6).plot(kind="bar", figsize=(10, 4))
ax.set_ylabel("million station-hours"); ax.set_title("01 ingest: rows per year per air-quality source")
save_fig(ax.get_figure(), "01_rows_per_year")
plt.show()
render_dq_report();
