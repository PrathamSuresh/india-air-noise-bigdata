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
# # 02 · Clean — staging → clean staging tables + unified stations dimension
#
# **What this stage does.**
# 1. Builds one **stations dimension** (`data/processed/stations/`) and maps station IDs across sources:
#    CPCB `site_123` ↔ Kaggle `DL001` ↔ OpenAQ location IDs, by normalised station name
#    (exact match first, then the closest name in the same city by edit distance). OpenAQ supplies lat/lon.
# 2. Cleans each air-quality source with the same rules, in this order:
#    1. drop rows with no pollutant value at all, 2. drop duplicate (station, hour) rows,
#    3. negative concentrations → NULL, PM2.5 > 1000 µg/m³ → NULL unless it is Diwali night,
#    4. stuck sensor (same value ≥ 6 consecutive hours) → NULL,
#    5. mark gaps; fill gaps of ≤ 3 hours by linear interpolation within a station; longer gaps stay NULL.
# 3. Cleans weather, fires and noise (range checks, duplicates, standard city names).
# 4. Logs rows/values removed **per rule per source** into `reports/data_quality_report.md`.
#
# **Inputs:** `data/staging/*` from 01. **Outputs:** `data/staging/clean/<source>/`, `data/processed/stations/`.
#
# **Why these rules.** A concentration cannot be negative (that is a calibration/offset error).
# PM2.5 above 1000 µg/m³ is beyond what Indian monitors normally report except in firecracker smoke, so it is kept
# only on Diwali night. A real atmosphere never holds a value *exactly* constant for 6 hours: that is a frozen
# sensor or a data-logger repeating its last value. Short gaps (≤ 3 h) are interpolated because pollution
# changes smoothly over a few hours; long gaps are not, because inventing a day of data would be fabrication.
# Bad values are set to NULL instead of deleting the whole row, because one broken NO2 sensor should not throw away
# the PM2.5 reading taken at the same hour.

# %%
import shutil
import time

import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.cleaning import (POLLUTANTS, add_short_gap_rows, count_nonnull, drop_duplicates, interpolate_short_gaps,
                          norm_name, null_impossible, null_stuck_runs, standardise_city)
from src.spark_session import get_spark
from src.utils import (dir_size, human_size, load_config, path, record_dq, render_dq_report, save_fig,
                       show_stage_summary)

spark = get_spark("02_clean")
cfg = load_config()
STG, CLEAN, PROC = path("staging"), path("staging", "clean"), path("processed")
ALIASES = cfg["city_aliases"]
C = cfg["cleaning"]
FOCUS = list(cfg["focus_cities"])

events = spark.read.parquet(str(STG / "events"))
DIWALI = [r.date.isoformat() for r in events.filter("event = 'Diwali' AND event_type = 'festival'").collect()]
print("Diwali dates:", DIWALI)

# %% [markdown]
# ## 1 · Stations dimension and ID mapping
# Names differ only in punctuation between sources (`"Secretariat, Amaravati - APPCB"` vs `"Secretariat Amaravati APPCB"`),
# so we compare a normalised name: lower case, letters and digits only. OpenAQ appends its location id to some
# names (`"… - DPCC-10487"`), which is stripped first.

# %%
cpcb_st = (spark.read.parquet(str(STG / "cpcb_stations"))
           .withColumn("city", standardise_city(F.col("city"), ALIASES))
           .withColumn("nname", norm_name(F.col("station_name"))))
kag_st = (spark.read.parquet(str(STG / "kaggle_stations"))
          .withColumn("city", standardise_city(F.col("city"), ALIASES))
          .withColumn("nname", norm_name(F.col("station_name"))))
oaq_loc = (spark.read.parquet(str(STG / "openaq_locations"))
           .withColumn("nname", norm_name(F.regexp_replace("name", r"-\d+$", ""))))


def best_match(left, right, lkey, rkey, same=None, max_dist=6):
    """Exact normalised-name match first; for the rest, the right-side row with the smallest Levenshtein
    distance (<= max_dist), optionally requiring column `same` (e.g. city) to be equal. Returns lkey -> rkey.
    Columns are renamed per side (l_/r_) so Spark never confuses the two sides of the join."""
    L = left.select(F.col(lkey), F.col("nname").alias("l_nname"), *([F.col(same).alias("l_same")] if same else []))
    R = right.select(F.col(rkey), F.col("nname").alias("r_nname"), *([F.col(same).alias("r_same")] if same else []))
    exact = (L.join(R, F.col("l_nname") == F.col("r_nname")).select(lkey, rkey).dropDuplicates([lkey])
             .withColumn("match", F.lit("exact")))
    rest = L.join(exact.select(lkey), lkey, "left_anti")
    dist = F.levenshtein(F.col("l_nname"), F.col("r_nname"))
    cond = dist <= max_dist
    if same:
        cond = cond & (F.col("l_same") == F.col("r_same"))
    w = Window.partitionBy(lkey).orderBy(dist)
    fuzzy = (rest.join(R, cond).withColumn("rn", F.row_number().over(w)).filter("rn = 1").select(lkey, rkey)
             .withColumn("match", F.lit("fuzzy")))
    return exact.unionByName(fuzzy)


# Kaggle -> CPCB (same city required for fuzzy matches)
k2c = best_match(kag_st.select(F.col("station_id").alias("kaggle_id"), "nname", "city"),
                 cpcb_st.select(F.col("station_id").alias("cpcb_id"), "nname", "city"),
                 "kaggle_id", "cpcb_id", same="city")
# CPCB -> OpenAQ location (for coordinates). Only OpenAQ CPCB-network providers are candidates.
oaq_cpcb = oaq_loc.filter(F.col("provider").isin("CPCB", "caaqm", "data.gov.in"))
c2o = best_match(cpcb_st.select(F.col("station_id").alias("cpcb_id"), "nname"),
                 oaq_cpcb.select("location_id", "nname"), "cpcb_id", "location_id", max_dist=4)
k2c, c2o = k2c.cache(), c2o.cache()
n_k, n_c = kag_st.count(), cpcb_st.count()
k2c_pd = k2c.groupBy("match").count().toPandas()
c2o_pd = c2o.groupBy("match").count().toPandas()
print(f"Kaggle stations: {n_k}, matched to CPCB:\n{k2c_pd}")
print(f"CPCB stations: {n_c}, matched to an OpenAQ location (coordinates):\n{c2o_pd}")

# %%
# Build the dimension: CPCB stations, plus Kaggle-only stations, plus non-CPCB OpenAQ monitors we downloaded.
coords = oaq_loc.select("location_id", "lat", "lon")
dim_cpcb = (cpcb_st
            .join(c2o.select(F.col("cpcb_id").alias("station_id"), "location_id"), "station_id", "left")
            .join(coords, "location_id", "left")
            .join(k2c.select("kaggle_id", F.col("cpcb_id").alias("station_id")), "station_id", "left")
            .select("station_id", "station_name", "city", "state", "lat", "lon", "kaggle_id",
                    F.col("location_id").alias("openaq_id"), "first_year", "last_year")
            .dropDuplicates(["station_id"]))
kag_only = (kag_st.join(k2c.select(F.col("kaggle_id").alias("station_id")), "station_id", "left_anti")
            .select(F.concat(F.lit("kgl_"), "station_id").alias("station_id"), "station_name", "city", "state",
                    F.lit(None).cast("double").alias("lat"), F.lit(None).cast("double").alias("lon"),
                    F.col("station_id").alias("kaggle_id"), F.lit(None).cast("long").alias("openaq_id"),
                    F.lit(None).cast("int").alias("first_year"), F.lit(None).cast("int").alias("last_year")))
oaq_long = spark.read.parquet(str(STG / "openaq_long"))
downloaded_ids = oaq_long.select("location_id").distinct()
# Downloaded OpenAQ monitors that are not already a CPCB station get their own id "oaq_<id>".
# Name matching misses some twins: OpenAQ republishes CPCB-network monitors (IITM, DPCC, TNPCB...) under other
# providers/spellings. A monitor within 0.5 km of a CPCB station with coordinates is the SAME instrument
# (checked: PM2.5 r ≈ 0.96 against its twin, < 0.1 % extra hours), so it is dropped, not added as a new station.
# Tiny cross join (≈ 25 × 565 rows) — fine here, a cross join is only a problem on big tables.
cpcb_xy = dim_cpcb.filter("lat IS NOT NULL").select(F.col("lat").alias("c_lat"), F.col("lon").alias("c_lon"))
oaq_twins = (oaq_loc.join(downloaded_ids, "location_id").crossJoin(F.broadcast(cpcb_xy))
             .withColumn("km", F.sqrt(((F.col("lat") - F.col("c_lat")) * 111) ** 2 +
                                      ((F.col("lon") - F.col("c_lon")) * 111 * F.cos(F.radians("lat"))) ** 2))
             .filter("km < 0.5").select("location_id").distinct())
print(f"OpenAQ monitors dropped as twins of a CPCB station (< 0.5 km): {oaq_twins.count()}")
oaq_only = (oaq_loc.join(downloaded_ids, "location_id")
            .join(c2o.select("location_id"), "location_id", "left_anti")
            .join(oaq_twins, "location_id", "left_anti")
            .select(F.concat(F.lit("oaq_"), F.col("location_id").cast("string")).alias("station_id"),
                    F.col("name").alias("station_name"), "city", F.lit(None).cast("string").alias("state"),
                    "lat", "lon", F.lit(None).cast("string").alias("kaggle_id"), F.col("location_id").alias("openaq_id"),
                    F.lit(2021).alias("first_year"), F.lit(None).cast("int").alias("last_year")))
stations = (dim_cpcb.unionByName(kag_only).unionByName(oaq_only)
            .withColumn("city", standardise_city(F.col("city"), ALIASES))
            .withColumn("is_focus_city", F.col("city").isin(FOCUS)))
stations.coalesce(1).write.mode("overwrite").parquet(str(PROC / "stations"))
stations = spark.read.parquet(str(PROC / "stations"))
n_st, st_nulls = show_stage_summary(stations, "processed/stations")
record_dq("02_clean", "stations_dimension", rows=n_st, cpcb=n_c, kaggle=n_k,
          kaggle_matched_to_cpcb=int(k2c.count()), with_coordinates=int(stations.filter("lat IS NOT NULL").count()))
stations.filter("is_focus_city").groupBy("city").count().orderBy("city").show()

# Lookup tables used below
kaggle_map = stations.filter("kaggle_id IS NOT NULL").select("kaggle_id", "station_id")
oaq_map = stations.filter("openaq_id IS NOT NULL").select(F.col("openaq_id").alias("location_id"), "station_id")


# %% [markdown]
# ## 2 · One cleaning function for every hourly air-quality table
# It returns the cleaned table and a dict of counts per rule. The counts use `count()` on non-null values at a few
# checkpoints: Spark is **lazy**, so nothing runs until an action like `count()` or `write()`; each checkpoint is
# an action that triggers the work up to that point.

# %%
START, END = cfg["dates"]["start"], cfg["dates"]["end"]


def clean_one_year(df, pols, out_name, partition):
    """All rules for one year of one source; appends the result. Returns counts per rule."""
    m = {}
    m["rows_in"] = df.count()
    # keep the configured date range (UTC->IST conversion pushes a few hours into 1 Jan of the next year)
    df = df.filter((F.col("ts") >= F.lit(START).cast("timestamp")) &
                   (F.col("ts") < F.date_add(F.lit(END).cast("date"), 1).cast("timestamp")))
    n_in_range = df.count()
    m["rows_outside_date_range"] = m["rows_in"] - n_in_range
    m["values_in"] = sum(count_nonnull(df, pols).values())

    # rule 0: rows where every pollutant is missing carry no information
    df = df.filter(F.greatest(*[F.col(p).isNotNull() for p in pols]))
    n_nonempty = df.count()
    m["rule0_empty_rows_dropped"] = n_in_range - n_nonempty

    # rule 1: duplicates on (station_id, ts)
    df = drop_duplicates(df)
    m["rule1_duplicate_rows_dropped"] = n_nonempty - df.count()

    # rule 2: impossible values -> NULL (no window, cheap)
    before = count_nonnull(df, pols)
    df = null_impossible(df, DIWALI, C["pm25_max"])
    after_imp = count_nonnull(df, pols)
    m["rule2_negative_or_pm25_cap_values"] = sum(before.values()) - sum(after_imp.values())
    m["rule2_pm25_values"] = before.get("pm25", 0) - after_imp.get("pm25", 0)

    # rule 3: stuck sensors -> NULL
    df = null_stuck_runs(df, pols, C["stuck_run_hours"]).persist()  # reused twice: compute the sort once
    after_stuck = count_nonnull(df, pols)
    m["rule3_stuck_values"] = sum(after_imp.values()) - sum(after_stuck.values())
    m["rule3_stuck_by_pollutant"] = {p: after_imp[p] - after_stuck[p] for p in pols}

    # rule 4: mark gaps, interpolate gaps <= 3 h; a row still empty afterwards is dropped
    out = add_short_gap_rows(df, C["max_interp_gap_hours"])
    out = interpolate_short_gaps(out, pols, C["max_interp_gap_hours"])
    out = (out.filter(F.greatest(*[F.col(p).isNotNull() for p in pols]))
              .withColumn("year", F.year("ts")).withColumn("month", F.month("ts")))
    out.repartition(*partition).write.mode("append").partitionBy(*partition).parquet(str(CLEAN / out_name))
    df.unpersist()
    # Spark deletes a finished shuffle's temp files only after the JVM garbage-collects it; force that now so
    # temp files do not pile up year after year on a nearly full disk.
    spark.sparkContext._jvm.System.gc()
    return m


def clean_air(df, source: str, out_name: str, partition=("year", "month"), resume=True):
    """Run the rules ONE YEAR AT A TIME. Why: the window rules sort by station and time; sorting 35 M rows at once
    spilled ~18 GB of temporary files and filled the laptop's disk. A year is <= 5 M rows and sorts comfortably.
    (A stuck run or gap that crosses midnight on 31 December is split in two: negligible.)
    resume=True keeps years already written (a committed year=YYYY folder) so a run stopped by a full disk can
    continue; each year's rule counts are saved next to the table and re-loaded."""
    import json
    pols = [p for p in POLLUTANTS if p in df.columns]
    mdir = CLEAN / "_metrics"
    mdir.mkdir(parents=True, exist_ok=True)
    done = {int(d.name.split("=")[1]) for d in (CLEAN / out_name).glob("year=*")} if resume else set()
    if not resume:
        shutil.rmtree(CLEAN / out_name, ignore_errors=True)
    shutil.rmtree(CLEAN / out_name / "_temporary", ignore_errors=True)   # debris of an interrupted write
    # include years that exist only in the output (their staging input may have been deleted to save disk)
    years = sorted({r.year for r in df.select("year").distinct().collect()} | done)
    total, stuck, missing_metrics = {}, {}, []
    for y in years:
        mfile = mdir / f"{out_name}_{y}.json"
        if y in done:
            if mfile.exists():
                m = json.loads(mfile.read_text())
            else:
                missing_metrics.append(y); print(f"  {source} {y}: already cleaned (kept)"); continue
            print(f"  {source} {y}: already cleaned (kept, metrics re-loaded)")
        else:
            t0 = time.time()
            m = clean_one_year(df.filter(F.col("year") == y), pols, out_name, partition)
            mfile.write_text(json.dumps(m))
            print(f"  {source} {y}: {m['rows_in']:,} rows in, {time.time() - t0:.0f}s")
        for k, v in m.items():
            if isinstance(v, dict):
                for p, n in v.items():
                    stuck[p] = stuck.get(p, 0) + n
            else:
                total[k] = total.get(k, 0) + v
    if missing_metrics:
        # Those years were cleaned by an earlier, interrupted run: their rule counts are not available here, so the
        # per-rule numbers already in the report (first complete run) are kept and only output totals are updated.
        print("  rule counts not re-computed for years", missing_metrics, "- keeping the earlier full-run counts")
        total = {"rule_counts_note": f"rule counts from first full run; years {missing_metrics} resumed"}
    out = spark.read.parquet(str(CLEAN / out_name))
    total["rows_out"] = out.count()
    total["values_out"] = sum(count_nonnull(out, pols).values())
    agg = out.agg(F.sum("n_interpolated").alias("i"), F.sum(F.col("is_filled_row").cast("int")).alias("r"),
                  F.sum(F.when(F.col("gap_hours_before") > C["max_interp_gap_hours"], 1).otherwise(0)).alias("g")).collect()[0]
    total["rule4_values_interpolated"] = int(agg["i"] or 0)
    total["rule4_hour_rows_inserted"] = int(agg["r"] or 0)
    total["long_gaps_marked"] = int(agg["g"] or 0)
    total["size_on_disk"] = human_size(dir_size(CLEAN / out_name))
    record_dq("02_clean", source, **total)
    for k, v in total.items():
        print(f"  {k:<36} {f'{v:,}' if isinstance(v, int) else v}")
    total["rule3_stuck_by_pollutant"] = stuck
    print("  stuck values by pollutant:", stuck)
    return out, total


# %% [markdown]
# ## 3 · CPCB hourly (from the 15-min archive)
# Before cleaning we also null out hours built from fewer than 2 of the 4 possible 15-min readings? **No** — an
# hourly mean from 1 reading is still a real measurement; `n_obs` is kept so later analysis can filter on it.

# %%
cpcb = spark.read.parquet(str(STG / "cpcb_hourly"))
cpcb_clean, cpcb_m = clean_air(cpcb, "cpcb_15min_hourly", "cpcb")
show_stage_summary(cpcb_clean, "clean/cpcb", n=5);

# %% [markdown]
# ## 4 · Kaggle station_hour (2015–2020) — mapped to the unified station_id

# %%
kag = (spark.read.parquet(str(STG / "kaggle_station_hour"))
       .withColumnRenamed("station_id", "kaggle_id")
       .join(F.broadcast(kaggle_map), "kaggle_id", "left")
       .withColumn("station_id", F.coalesce("station_id", F.concat(F.lit("kgl_"), "kaggle_id")))
       .drop("kaggle_id", "aqi_bucket"))
kag_clean, kag_m = clean_air(kag, "kaggle_station_hour", "kaggle")
show_stage_summary(kag_clean, "clean/kaggle", n=5);

# %% [markdown]
# ## 5 · OpenAQ (non-CPCB monitors, 2021+) — units to µg/m³ (CO: mg/m³), long → hourly wide
# Conversion at 25 °C, 1 atm: µg/m³ = ppb × molecular weight / 24.45.

# %%
oaq_long.groupBy("parameter", "units").count().orderBy(F.desc("count")).show(20, truncate=False)
MW = {"no2": 46.01, "so2": 64.07, "o3": 48.00, "co": 28.01, "no": 30.01, "nox": 46.01}
val = F.col("value")
p = F.col("parameter")
u = F.lower(F.col("units"))
conv = (F.when(u == "ppb", val * F.create_map(*[x for k, v in MW.items() for x in (F.lit(k), F.lit(v / 24.45))])[p])
         .when(u == "ppm", val * 1000 * F.create_map(*[x for k, v in MW.items() for x in (F.lit(k), F.lit(v / 24.45))])[p])
         .otherwise(val))
conv = F.when(p == "co", conv / 1000).otherwise(conv)  # CO is reported in mg/m3 everywhere else
oaq_keep = ["pm25", "pm10", "no2", "so2", "co", "o3", "no", "nox"]
oaq_hourly = (oaq_long.filter(p.isin(oaq_keep))
              .join(F.broadcast(oaq_twins), "location_id", "left_anti")   # same instrument as a CPCB station
              .withColumn("v", F.when(F.isnan("value"), None).otherwise(conv))
              .withColumn("ts", F.date_trunc("hour", "ts"))
              .groupBy("location_id", "ts").pivot("parameter", oaq_keep).agg(F.avg("v"))
              .join(F.broadcast(oaq_map), "location_id", "left")
              .withColumn("station_id", F.coalesce("station_id", F.concat(F.lit("oaq_"), F.col("location_id").cast("string"))))
              .drop("location_id").withColumn("year", F.year("ts")))
oaq_clean, oaq_m = clean_air(oaq_hourly, "openaq", "openaq", partition=("year",))
show_stage_summary(oaq_clean, "clean/openaq", n=5);

# %% [markdown]
# ## 6 · Weather (Open-Meteo): duplicates and physical range checks

# %%
wx = spark.read.parquet(str(STG / "weather_hourly"))
n_in = wx.count()
wx = wx.dropDuplicates(["city", "ts"])
n_dedup = wx.count()
ranges = {"temp_c": (-15, 55), "rh": (0, 100), "precip_mm": (0, 300), "wind_kmh": (0, 200),
          "wind_dir": (0, 360), "blh_m": (0, 6000)}
out_of_range = wx.agg(*[F.sum(((F.col(c) < lo) | (F.col(c) > hi)).cast("int")).alias(c)
                        for c, (lo, hi) in ranges.items() if c in wx.columns]).collect()[0].asDict()
for c, (lo, hi) in ranges.items():
    if c in wx.columns:
        wx = wx.withColumn(c, F.when((F.col(c) < lo) | (F.col(c) > hi), None).otherwise(F.col(c)))
wx.repartition("year").write.mode("overwrite").partitionBy("year").parquet(str(CLEAN / "weather"))
wx = spark.read.parquet(str(CLEAN / "weather"))
n_out, _ = show_stage_summary(wx, "clean/weather")
record_dq("02_clean", "open_meteo", rows_in=n_in, duplicate_rows_dropped=n_in - n_dedup,
          out_of_range_values=int(sum(v or 0 for v in out_of_range.values())), rows_out=n_out)

# %% [markdown]
# ## 7 · FIRMS fires: duplicates and low-confidence detections
# MODIS confidence is 0–100 %. Below 30 % NASA calls it "low confidence" (often hot surfaces, not fires); we drop it.

# %%
fires = spark.read.parquet(str(STG / "firms"))
n_in = fires.count()
fires = fires.dropDuplicates(["latitude", "longitude", "ts", "satellite"])
n_dedup = fires.count()
fires = fires.filter(F.col("confidence") >= 30)
fires.repartition("year").write.mode("overwrite").partitionBy("year").parquet(str(CLEAN / "firms"))
fires = spark.read.parquet(str(CLEAN / "firms"))
n_out, _ = show_stage_summary(fires, "clean/firms")
record_dq("02_clean", "firms_modis", rows_in=n_in, duplicate_rows_dropped=n_in - n_dedup,
          low_confidence_dropped=n_dedup - n_out, rows_out=n_out)

# %% [markdown]
# ## 8 · Noise: standard city names, plausible dB range (30–120 dB(A)), duplicates

# %%
noise = spark.read.parquet(str(STG / "noise_station_month"))
noise_st = spark.read.parquet(str(STG / "noise_stations")).withColumn("city", standardise_city(F.col("city"), ALIASES))
n_in = noise.count()
noise = noise.dropDuplicates(["station_id", "year", "month"])
n_dedup = noise.count()
bad = ~F.col("day_db").between(30, 120) | ~F.col("night_db").between(30, 120)
n_bad = noise.filter(bad).count()
noise = (noise.filter(~bad | F.col("day_db").isNull() | F.col("night_db").isNull())
         .join(F.broadcast(noise_st), "station_id", "left"))
noise.coalesce(1).write.mode("overwrite").parquet(str(CLEAN / "noise"))
noise = spark.read.parquet(str(CLEAN / "noise"))
n_out, _ = show_stage_summary(noise, "clean/noise")
record_dq("02_clean", "noise_station_month", rows_in=n_in, duplicate_rows_dropped=n_in - n_dedup,
          out_of_range_rows_dropped=n_bad, rows_out=n_out)
noise.groupBy("city").agg(F.countDistinct("station_id").alias("stations"), F.min("year"), F.max("year")).show()

# %% [markdown]
# ## 9 · Sanity chart: values removed per rule (CPCB)

# %%
import json
from src.utils import DQ_JSON
dq = json.loads(DQ_JSON.read_text())["02_clean"]["cpcb_15min_hourly"]   # complete-run counts (also after a resume)
stuck = pd.Series(cpcb_m["rule3_stuck_by_pollutant"]).sort_values(ascending=False)
fig, axes = plt.subplots(1, 2, figsize=(13, 4))
rules = pd.Series({"empty rows (rows)": dq.get("rule0_empty_rows_dropped", 0),
                   "duplicates (rows)": dq.get("rule1_duplicate_rows_dropped", 0),
                   "negative / PM2.5 cap (values)": dq.get("rule2_negative_or_pm25_cap_values", 0),
                   "stuck sensor (values)": dq.get("rule3_stuck_values", 0),
                   "interpolated (values added)": dq.get("rule4_values_interpolated", 0)})
(rules / 1e6).plot.barh(ax=axes[0], color="#4C72B0")
axes[0].set_xlabel("millions"); axes[0].set_title("CPCB: effect of each cleaning rule")
if len(stuck):
    (stuck / 1e3).plot.bar(ax=axes[1], color="#DD8452")
    axes[1].set_ylabel("thousand values (years cleaned in this run)")
axes[1].set_title("CPCB: stuck-sensor values removed by pollutant")
save_fig(fig, "02_cleaning_rules")
plt.show()

for name in ["cpcb", "kaggle", "openaq", "weather", "firms", "noise"]:
    print(f"clean/{name:<8} {human_size(dir_size(CLEAN / name))}")
print(render_dq_report())
