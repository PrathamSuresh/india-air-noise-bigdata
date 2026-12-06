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
# # 03 · Join & enrich — one `observations_enriched` table
#
# **What this stage does.**
# 1. Checks that the clean air-quality sources line up in time (lag correlation), then merges them into one
#    **observations** table: one row per (station, hour). Where sources overlap, each pollutant value is taken from
#    the highest-priority source that has it: **CPCB archive (1) > Kaggle (2) > OpenAQ (3)**.
# 2. **Broadcast-joins** the small tables: stations, calendar events, lockdown phases, daily fire counts, monthly noise.
# 3. Joins **weather** by city + hour (focus cities), **noise** by city + month (noise data is monthly, area level),
#    and **fires**: daily MODIS detections inside a Punjab + Haryana box upwind of Delhi.
# 4. Adds features: hour, day of week, month, season, is_holiday, festival, days from Diwali, lockdown phase.
#
# **Input:** `data/staging/clean/*`, `data/processed/stations`. **Output:** `data/processed/observations_enriched/`
# (partitioned by year, month).
#
# **Why this priority?** The CPCB archive is the most complete (2015–2025, 15-min resolution averaged to hourly, the
# official network). Kaggle is the same CPCB network for 2015–2020 but already processed by a third party, so it
# only fills holes. OpenAQ here only holds non-CPCB monitors, so it rarely overlaps at all.
#
# **Why broadcast joins?** A normal join shuffles *both* tables across partitions by the join key. When one table is
# tiny (≈600 stations, ≈230 calendar days), Spark can instead copy it whole to every task, so the 30-million-row
# table is never shuffled. That is a broadcast (map-side) join.

# %%
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import functions as F

from src.cleaning import POLLUTANTS
from src.spark_session import get_spark
from src.utils import (dir_size, human_size, load_config, path, record_dq, render_dq_report, save_fig,
                       show_stage_summary)

spark = get_spark("03_join_enrich")
cfg = load_config()
STG, CLEAN, PROC = path("staging"), path("staging", "clean"), path("processed")

stations = spark.read.parquet(str(PROC / "stations"))
cpcb = spark.read.parquet(str(CLEAN / "cpcb"))
kag = spark.read.parquet(str(CLEAN / "kaggle"))
oaq = spark.read.parquet(str(CLEAN / "openaq"))

# %% [markdown]
# ## 1 · Do the sources agree on time? (lag check, Kaggle vs CPCB, matched stations, 2019)
# If one source labels an hour by its start and the other by its end, the series are shifted by one hour and the
# correlation peaks at lag ±1 instead of 0; a time-zone mistake shows up as a peak near ±5 h. We test lags −6…+6 h on
# the overlapping year 2019 (this test is how the mislabelled CPCB time zone was found — see 01).

# %%
lags = {}
c19 = cpcb.filter("year = 2019").select("station_id", "ts", F.col("pm25").alias("c"))
k19 = kag.filter("year = 2019").select("station_id", F.col("ts").alias("kts"), F.col("pm25").alias("k"))
for lag in range(-6, 7):
    j = c19.join(k19.withColumn("kts", F.col("kts") + F.expr(f"make_dt_interval(0, {lag})")),
                 (c19.station_id == k19.station_id) & (c19.ts == F.col("kts")))
    r = j.agg(F.corr("c", "k").alias("r"), F.count("*").alias("n")).collect()[0]
    lags[lag] = (r["r"], r["n"])
    print(f"Kaggle shifted {lag:+d} h: corr = {r['r']:.4f} over {r['n']:,} station-hours")
best_lag = max(lags, key=lambda k: lags[k][0] or -1)
print("best lag:", best_lag)
record_dq("03_join_enrich", "kaggle_vs_cpcb_alignment", best_lag_hours=best_lag,
          corr_at_best=round(lags[best_lag][0], 4), corr_at_0=round(lags[0][0], 4))

# %% [markdown]
# ## 2 · Merge the three air-quality sources with a priority rule
# `min_by(value, priority)` returns the value from the row with the smallest priority number; NULL values get
# priority 99 so a NULL from CPCB never hides a real value from Kaggle.

# %%
kag_shifted = kag.withColumn("ts", F.col("ts") + F.expr(f"make_dt_interval(0, {best_lag})"))
SRC = [("cpcb", 1, cpcb), ("kaggle", 2, kag_shifted), ("openaq", 3, oaq)]
cols = POLLUTANTS
MET = ["temp_c", "rh", "ws", "wd", "rf"]


def pick(c):
    return F.expr(f"min_by({c}, CASE WHEN {c} IS NULL THEN 99 ELSE priority END)").alias(c)


def merged_year(year):
    """Union the three sources for one year and keep one row per (station, hour)."""
    parts = []
    for name, prio, df in SRC:
        df = df.filter(F.col("year") == year)
        sel = [F.col(p) if p in df.columns else F.lit(None).cast("double").alias(p) for p in cols]
        extra = [F.col(c) if c in df.columns else F.lit(None).cast("double").alias(c) for c in MET]
        parts.append(df.select("station_id", "ts", *sel, *extra,
                               F.coalesce(F.col("n_interpolated"), F.lit(0)).alias("n_interpolated"),
                               F.lit(name).alias("source"), F.lit(prio).alias("priority")))
    union = parts[0].unionByName(parts[1]).unionByName(parts[2])
    obs = (union.groupBy("station_id", "ts")
           .agg(*[pick(c) for c in cols + MET],
                F.expr("min_by(source, CASE WHEN pm25 IS NULL THEN 99 ELSE priority END)").alias("pm25_source"),
                F.concat_ws("+", F.array_sort(F.collect_set("source"))).alias("sources"),
                F.expr("min_by(n_interpolated, priority)").alias("n_interpolated")))
    return union, obs


# %% [markdown]
# ## 3 · Small dimension tables (all broadcast)

# %%
events = spark.read.parquet(str(STG / "events"))
lockdown = spark.read.parquet(str(STG / "lockdown"))
cal = (events.groupBy("date")
       .agg(F.max(F.when(F.col("event_type") == "festival", 1).otherwise(0)).alias("is_festival"),
            F.concat_ws(" / ", F.collect_set(F.when(F.col("event_type") == "festival", F.col("event")))).alias("festival"),
            F.concat_ws(" / ", F.collect_set("event")).alias("events"))
       .withColumn("festival", F.when(F.col("festival") == "", None).otherwise(F.col("festival")))
       .withColumn("is_holiday", F.lit(True)))
diwali = events.filter("event = 'Diwali' AND event_type = 'festival'").select(F.year("date").alias("year"), F.col("date").alias("diwali_date"))

# Fires: daily MODIS detections in the Punjab + Haryana box (stubble burning region upwind of Delhi in Oct-Nov)
box = cfg["sources"]["stubble_box"]
fires = spark.read.parquet(str(CLEAN / "firms"))
fires_daily = (fires.filter(F.col("latitude").between(box["south"], box["north"])
                            & F.col("longitude").between(box["west"], box["east"]))
               .groupBy(F.col("date_ist").alias("date"))
               .agg(F.count("*").alias("fires_pb_hr"), F.round(F.sum("frp"), 1).alias("fire_frp_pb_hr")))
fires_india = fires.groupBy(F.col("date_ist").alias("date")).agg(F.count("*").alias("fires_india"))
fires_daily = fires_india.join(fires_daily, "date", "left").fillna({"fires_pb_hr": 0, "fire_frp_pb_hr": 0.0})
print("fire-days:", fires_daily.count())

# Noise: city x month mean of station Leq (day and night), plus the share of stations above their limit
noise = spark.read.parquet(str(CLEAN / "noise"))
noise_cm = (noise.groupBy("city", "year", "month")
            .agg(F.round(F.avg("day_db"), 1).alias("noise_day_db"), F.round(F.avg("night_db"), 1).alias("noise_night_db"),
                 F.round(F.avg((F.col("day_db") > F.col("day_limit_db")).cast("int")), 2).alias("noise_day_exceed_share")))

weather = (spark.read.parquet(str(CLEAN / "weather"))
           .select("city", "ts", F.col("temp_c").alias("wx_temp_c"), F.col("rh").alias("wx_rh"), "precip_mm",
                   "wind_kmh", "wind_dir", "blh_m"))
st = stations.select("station_id", "station_name", "city", "state", "lat", "lon", "is_focus_city")

# %% [markdown]
# ## 4 · Join everything and add features (written one year at a time)

# %%
season = (F.when(F.col("month").isin(12, 1, 2), "winter").when(F.col("month").isin(3, 4, 5), "summer")
          .when(F.col("month").isin(6, 7, 8, 9), "monsoon").otherwise("post_monsoon"))


def enrich(obs):
    return (obs
            .join(F.broadcast(st), "station_id", "left")
            .withColumn("date", F.to_date("ts"))
            .withColumn("year", F.year("ts")).withColumn("month", F.month("ts"))
            .withColumn("hour", F.hour("ts")).withColumn("dow", F.dayofweek("ts"))   # 1 = Sunday
            .withColumn("is_weekend", F.col("dow").isin(1, 7))
            .withColumn("season", season)
            .join(F.broadcast(cal), "date", "left")
            .fillna({"is_holiday": False, "is_festival": 0})
            .join(F.broadcast(diwali), "year", "left")
            .withColumn("days_from_diwali", F.datediff("date", "diwali_date"))
            .drop("diwali_date")
            # range join on a 5-row table: broadcast nested-loop join, no shuffle
            .join(F.broadcast(lockdown), (F.col("date") >= F.col("start_date")) & (F.col("date") <= F.col("end_date")), "left")
            .withColumnRenamed("phase", "lockdown_phase").drop("start_date", "end_date")
            .join(F.broadcast(fires_daily), "date", "left")
            .join(F.broadcast(noise_cm), ["city", "year", "month"], "left")
            .join(weather, ["city", "ts"], "left"))      # weather (~0.7 M rows) is joined by city + hour


# One year at a time (same reason as in 02: keep each shuffle small on a laptop disk).
import shutil
import time
OUT = PROC / "observations_enriched"
RESUME = True   # keep years already written (a run stopped by the disk guard can continue)
done = {int(d.name.split("=")[1]) for d in OUT.glob("year=*")} if RESUME else set()
if not RESUME:
    shutil.rmtree(OUT, ignore_errors=True)
shutil.rmtree(OUT / "_temporary", ignore_errors=True)
n_union = 0
years = sorted(r.year for r in cpcb.select("year").distinct().union(kag.select("year").distinct())
               .union(oaq.select("year").distinct()).distinct().collect())
for y in years:
    if y in done:
        print(f"{y}: already written (kept)"); continue
    t0 = time.time()
    union, obs = merged_year(y)
    n_union += union.count()
    (enrich(obs).repartition("month")
     .write.mode("append").partitionBy("year", "month").parquet(str(OUT)))
    spark.sparkContext._jvm.System.gc()   # lets Spark delete this year's shuffle files (disk is tight)
    print(f"{y}: done in {time.time() - t0:.0f}s")

# %%
oe = spark.read.parquet(str(PROC / "observations_enriched"))
n_out, nulls = show_stage_summary(oe, "processed/observations_enriched", n=5)
if done:   # union size only known for the years processed in this run
    record_dq("03_join_enrich", "observations_enriched", rows_out=n_out, pm25_null_pct=nulls["pm25"],
              size_on_disk=human_size(dir_size(PROC / "observations_enriched")),
              note=f"resumed run; years {sorted(done)} written earlier")
else:
    record_dq("03_join_enrich", "observations_enriched", union_rows=n_union, rows_out=n_out,
              overlap_rows_merged=n_union - n_out, size_on_disk=human_size(dir_size(PROC / "observations_enriched")),
              pm25_null_pct=nulls["pm25"])

# %%
# How often did each source win? and how complete is weather for focus cities?
oe.groupBy("pm25_source").count().orderBy(F.desc("count")).show()
oe.groupBy("sources").count().orderBy(F.desc("count")).show()
foc = oe.filter("is_focus_city")
wx_null = foc.agg(F.avg(F.col("wx_temp_c").isNull().cast("int")).alias("x")).collect()[0]["x"]
print(f"focus-city rows without weather: {wx_null:.2%}")
record_dq("03_join_enrich", "observations_enriched", weather_null_pct_focus=round(100 * wx_null, 2))
print("rows without a station match (city NULL):", oe.filter("city IS NULL").count())

# %% [markdown]
# ## 5 · Sanity chart: national daily mean PM2.5 with source shares

# %%
daily = (oe.groupBy("date").agg(F.avg("pm25").alias("pm25"), F.countDistinct("station_id").alias("stations"))
         .orderBy("date").toPandas())        # ~4,000 rows: safe to bring to pandas
daily["date"] = pd.to_datetime(daily["date"])
daily = daily[(daily.date >= "2015-01-01")]
fig, ax = plt.subplots(2, 1, figsize=(12, 6), sharex=True)
ax[0].plot(daily.date, daily.pm25.rolling(7, min_periods=1).mean(), lw=0.8)
ax[0].set_ylabel("PM2.5 µg/m³ (7-day mean)"); ax[0].set_title("All-India station-average PM2.5")
ax[1].plot(daily.date, daily.stations, color="gray", lw=0.8); ax[1].set_ylabel("stations reporting")
save_fig(fig, "03_national_daily_pm25")
plt.show()
render_dq_report();
