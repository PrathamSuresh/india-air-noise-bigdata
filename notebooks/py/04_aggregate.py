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
# # 04 · Aggregate — Spark SQL summary tables
#
# **What this stage does.** Registers the enriched observations as a SQL view and builds the summary tables the
# analysis notebooks use, each saved as Parquet in `data/processed/agg/<name>/`:
#
# | table | grain | used for |
# |---|---|---|
# | `station_hour_dow` | station × hour of day × day of week | daily curves, Bengaluru heatmap, clustering |
# | `city_month` | city × year × month | seasonal curves |
# | `city_year` | city × year | long-term trend, rankings |
# | `national_daily` | date | national picture |
# | `station_day` | station × date (+ weather, fires, calendar) | prediction (07), Diwali, lockdown |
# | `city_day` | city × date | Diwali, lockdown, weather, stubble-burning analysis |
#
# **Why.** The hourly table has tens of millions of rows; the questions are about averages over groups. Doing the
# `GROUP BY` once in Spark and saving small tables means the analysis notebooks run in seconds.
#
# **Completeness rule.** A station-day mean counts only if the station reported at least **16 of 24 hours** (75 %, the
# rule CPCB itself uses for a valid 24-h average). Otherwise a day with only clean night-time hours would look
# artificially good.

# %%
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import dir_size, human_size, path, record_dq, render_dq_report, save_fig, show_stage_summary

spark = get_spark("04_aggregate")
PROC = path("processed")
AGG = PROC / "agg"
spark.read.parquet(str(PROC / "observations_enriched")).createOrReplaceTempView("obs")
P = ["pm25", "pm10", "no2", "so2", "co", "o3"]
avg_cols = ", ".join(f"ROUND(AVG({p}), 2) AS {p}" for p in P)


def save(sql: str, name: str, partition=None):
    df = spark.sql(sql)
    w = df.write.mode("overwrite")
    (w.partitionBy(partition) if partition else w).parquet(str(AGG / name))
    out = spark.read.parquet(str(AGG / name))
    n, _ = show_stage_summary(out, f"agg/{name}", n=3)
    record_dq("04_aggregate", name, rows=n, size_on_disk=human_size(dir_size(AGG / name)))
    out.createOrReplaceTempView(name)
    return out


# %%
save(f"""
SELECT station_id, FIRST(station_name) AS station_name, FIRST(city) AS city, hour, dow,
       {avg_cols}, COUNT(*) AS n_hours
FROM obs
WHERE city IS NOT NULL
GROUP BY station_id, hour, dow
""", "station_hour_dow")

# %%
station_day = save(f"""
SELECT station_id, FIRST(city) AS city, FIRST(state) AS state, date,
       FIRST(year) AS year, FIRST(month) AS month, FIRST(dow) AS dow, FIRST(season) AS season,
       {avg_cols}, COUNT(pm25) AS n_hours_pm25,
       MAX(pm25) AS pm25_max_hour,
       FIRST(is_holiday) AS is_holiday, FIRST(festival) AS festival, FIRST(days_from_diwali) AS days_from_diwali,
       FIRST(lockdown_phase) AS lockdown_phase,
       FIRST(fires_pb_hr) AS fires_pb_hr, FIRST(fires_india) AS fires_india,
       AVG(wx_temp_c) AS temp_c, AVG(wx_rh) AS rh, SUM(precip_mm) AS precip_mm,
       AVG(wind_kmh) AS wind_kmh, AVG(blh_m) AS blh_m,
       FIRST(noise_day_db) AS noise_day_db, FIRST(noise_night_db) AS noise_night_db
FROM obs
WHERE city IS NOT NULL
GROUP BY station_id, date
""", "station_day", partition="year")

# %%
# City-day: average of VALID station-days (>= 16 hours of PM2.5) in the city
save(f"""
SELECT city, date, FIRST(year) AS year, FIRST(month) AS month, FIRST(season) AS season,
       {avg_cols}, COUNT(DISTINCT station_id) AS n_stations,
       FIRST(is_holiday) AS is_holiday, FIRST(festival) AS festival, FIRST(days_from_diwali) AS days_from_diwali,
       FIRST(lockdown_phase) AS lockdown_phase, FIRST(fires_pb_hr) AS fires_pb_hr,
       AVG(temp_c) AS temp_c, AVG(rh) AS rh, AVG(precip_mm) AS precip_mm, AVG(wind_kmh) AS wind_kmh,
       AVG(blh_m) AS blh_m, FIRST(noise_day_db) AS noise_day_db, FIRST(noise_night_db) AS noise_night_db
FROM station_day
WHERE n_hours_pm25 >= 16 OR pm25 IS NULL
GROUP BY city, date
""", "city_day")

# %%
save(f"""
SELECT city, year, month, {avg_cols},
       COUNT(DISTINCT station_id) AS n_stations, COUNT(*) AS n_station_days
FROM station_day WHERE n_hours_pm25 >= 16
GROUP BY city, year, month
""", "city_month")

save(f"""
SELECT city, year, {avg_cols},
       COUNT(DISTINCT station_id) AS n_stations, COUNT(*) AS n_station_days
FROM station_day WHERE n_hours_pm25 >= 16
GROUP BY city, year
""", "city_year")

save(f"""
SELECT date, {avg_cols}, COUNT(DISTINCT station_id) AS n_stations, COUNT(DISTINCT city) AS n_cities
FROM station_day WHERE n_hours_pm25 >= 16
GROUP BY date
""", "national_daily")

# %% [markdown]
# Spark SQL and the DataFrame API compile to the **same plan**. `EXPLAIN` shows it: a partial `HashAggregate` on each
# partition, an `Exchange` (shuffle) by the group key, then the final `HashAggregate`.

# %%
spark.sql("SELECT city, year, AVG(pm25) FROM obs GROUP BY city, year").explain()

# %% [markdown]
# ## Sanity chart: focus-city yearly PM2.5

# %%
from src.utils import load_config
focus = list(load_config()["focus_cities"])
cy = spark.table("city_year").filter(F.col("city").isin(focus)).toPandas()
pv = cy.pivot(index="year", columns="city", values="pm25").sort_index()
ax = pv.plot(marker="o", figsize=(10, 4.5))
ax.set_ylabel("PM2.5 µg/m³ (annual mean of valid station-days)")
ax.set_title("Focus cities: annual PM2.5"); ax.axhline(40, ls="--", c="gray", lw=0.8)
ax.text(pv.index.min(), 42, "Indian annual standard 40 µg/m³", fontsize=8, color="gray")
save_fig(ax.get_figure(), "04_focus_city_year_pm25")
plt.show()
render_dq_report();
