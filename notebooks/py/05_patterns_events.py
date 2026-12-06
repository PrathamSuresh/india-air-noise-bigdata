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
# # 05 · Patterns & events — research questions 1–6 and the Bengaluru section
#
# **What this stage does.** Answers, from the aggregate tables of stage 04 (and the hourly table where needed):
# 1. **Where and when is air worst?** city ranking, daily (hourly) curve, seasonal curve, long-term trend.
# 2. **Diwali effect:** 7 days before vs after, peak jump, days to recover.
# 3. **Lockdown natural experiment:** 2020 lockdown weeks vs the same weeks in 2018–2019.
# 4. **Weather effect:** rain, wind, temperature, humidity, boundary-layer height vs PM2.5.
# 5. **Stubble burning:** Punjab/Haryana fire counts vs Delhi PM2.5 at lags of 0–3 days.
# 6. **Noise:** day vs night, CPCB limits, festival months.
# 9. **Bengaluru:** station × hour heatmap, best and worst hours and areas.
#
# **Inputs:** `data/processed/agg/*`, `data/processed/observations_enriched`, `data/staging/clean/noise`.
# **Outputs:** charts in `reports/figures/05_*.png`; findings in MongoDB collections
# `city_rankings`, `city_trends`, `diwali_effect`, `lockdown_effect`, `weather_effect`, `stubble_lag`,
# `noise_summary`, `bengaluru_hourly`.
#
# **Why this way.** Heavy lifting (grouping tens of millions of rows) happened in Spark in stage 04. The tables used
# here are small (thousands of rows), so converting them with `toPandas()` for statistics and plotting is safe.

# %%
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import load_config, path, save_fig, to_mongo

spark = get_spark("05_patterns_events")
cfg = load_config()
FOCUS = list(cfg["focus_cities"])
AGG, PROC = path("processed", "agg"), path("processed")
city_day = spark.read.parquet(str(AGG / "city_day")).toPandas()
city_day["date"] = pd.to_datetime(city_day["date"])
city_year = spark.read.parquet(str(AGG / "city_year")).toPandas()
city_month = spark.read.parquet(str(AGG / "city_month")).toPandas()
print(f"city_day {len(city_day):,} rows, {city_day.city.nunique()} cities, "
      f"{city_day.date.min():%Y-%m-%d} → {city_day.date.max():%Y-%m-%d}")
plt.rcParams.update({"figure.dpi": 100, "axes.grid": True, "grid.alpha": 0.3})

# %% [markdown]
# ## RQ1 · Where and when is the air worst?
# ### City ranking
# Mean of annual means (2015–2025). A year counts only if it has ≥ 100 valid station-days, and a city is ranked only
# with **at least 5 such years** (thresholds in `config.yaml → ranking`).
#
# **The 5-year rule, and why:** a city with 2–3 years is ranked on whatever those years happened to be (one bad winter
# or a single industrial episode), while a 5+ year mean averages out year-to-year weather, so all ranked cities are
# compared on a similar footing. This removes e.g. Byrnihat (data only 2023–2025), which a 3-year rule had ranked #1.

# %%
RK = cfg["ranking"]
cy = city_year[city_year.n_station_days >= RK["min_station_days_per_year"]]
per_city = cy.groupby("city").agg(pm25=("pm25", "mean"), years=("year", "nunique"), station_days=("n_station_days", "sum"),
                                  first_year=("year", "min"), last_year=("year", "max"))
ok = (per_city.years >= RK["min_years"]) & (per_city.station_days >= RK["min_station_days"])
rank = per_city[ok].sort_values("pm25", ascending=False)
rank["rank"] = np.arange(1, len(rank) + 1)
excluded = per_city[~ok].sort_values("pm25", ascending=False)
print(f"{len(rank)} cities ranked (≥ {RK['min_years']} years); {len(excluded)} cities excluded for short records")
print("most polluted excluded cities (not ranked):\n", excluded.head(5).round(1).to_string())
print(rank.head(15).round(1).to_string())
print("...\ncleanest:\n", rank.tail(10).round(1).to_string())
fig, ax = plt.subplots(1, 2, figsize=(13, 6))
rank.head(20).pm25[::-1].plot.barh(ax=ax[0], color="#C44E52"); ax[0].set_title("20 most polluted cities (mean PM2.5)")
rank.tail(20).pm25[::-1].plot.barh(ax=ax[1], color="#55A868"); ax[1].set_title("20 cleanest cities (mean PM2.5)")
for a in ax:
    a.axvline(40, ls="--", c="gray", lw=0.8); a.set_xlabel("µg/m³ (dashed: Indian annual standard 40)")
save_fig(fig, "05_rq1_city_ranking"); plt.show()
to_mongo("city_rankings", rank.reset_index().round(2), indexes=["city", "rank"])

# %% [markdown]
# ### Daily curve (hour of day) and seasonal curve, focus cities
# PM2.5 peaks at night and early morning: after sunset the ground cools, the boundary layer (the mixing "lid") drops
# to a few hundred metres and traps emissions near the ground. In the afternoon the sun heats the ground, the layer
# rises to 1–3 km and pollution is diluted. NO2 has an extra evening rush-hour peak.

# %%
shd = spark.read.parquet(str(AGG / "station_hour_dow"))
city_hour = (shd.filter(F.col("city").isin(FOCUS)).groupBy("city", "hour")
             .agg(F.avg("pm25").alias("pm25"), F.avg("no2").alias("no2"), F.avg("o3").alias("o3")).toPandas())
cm = city_month[city_month.city.isin(FOCUS)].groupby(["city", "month"])[["pm25", "no2"]].mean().reset_index()
fig, ax = plt.subplots(1, 3, figsize=(16, 4.5))
for c in FOCUS:
    h = city_hour[city_hour.city == c].sort_values("hour")
    ax[0].plot(h.hour, h.pm25, label=c); ax[1].plot(h.hour, h.no2, label=c)
    m = cm[cm.city == c].sort_values("month"); ax[2].plot(m.month, m.pm25, marker="o", label=c)
ax[0].set_title("PM2.5 by hour of day (IST)"); ax[1].set_title("NO2 by hour of day (IST)")
ax[2].set_title("PM2.5 by month"); ax[2].set_xticks(range(1, 13))
for a in ax[:2]:
    a.set_xticks(range(0, 24, 3)); a.set_xlabel("hour")
ax[0].set_ylabel("µg/m³"); ax[2].legend(fontsize=8)
save_fig(fig, "05_rq1_daily_seasonal_curves"); plt.show()
worst_hour = city_hour.loc[city_hour.groupby("city").pm25.idxmax(), ["city", "hour", "pm25"]]
best_hour = city_hour.loc[city_hour.groupby("city").pm25.idxmin(), ["city", "hour", "pm25"]]
print("worst hour per city:\n", worst_hour.to_string(index=False), "\nbest hour per city:\n", best_hour.to_string(index=False))

# %% [markdown]
# ### Long-term trend per city
# Slope of a straight line through the annual means (µg/m³ per year), for cities with ≥ 5 years of data.
# Negative = improving. 2020 (lockdown) is included; it pulls slopes slightly down.

# %%
trends = []
for c, g in cy.groupby("city"):
    g = g.dropna(subset=["pm25"])
    if g.year.nunique() >= 5:
        slope, intercept = np.polyfit(g.year, g.pm25, 1)
        trends.append({"city": c, "slope_per_year": slope, "years": g.year.nunique(), "first_year": int(g.year.min()),
                       "last_year": int(g.year.max()), "pm25_first": float(g.sort_values("year").pm25.iloc[0]),
                       "pm25_last": float(g.sort_values("year").pm25.iloc[-1]), "is_focus": c in FOCUS})
trends = pd.DataFrame(trends).sort_values("slope_per_year")
print(trends[trends.is_focus].round(2).to_string(index=False))
print(f"{(trends.slope_per_year < 0).sum()} of {len(trends)} cities have a falling PM2.5 trend")
fig, ax = plt.subplots(figsize=(10, 4.5))
pv = cy[cy.city.isin(FOCUS)].pivot(index="year", columns="city", values="pm25")
pv.plot(ax=ax, marker="o"); ax.set_ylabel("annual mean PM2.5 µg/m³"); ax.set_title("Focus cities: long-term PM2.5 trend")
save_fig(fig, "05_rq1_trend"); plt.show()
to_mongo("city_trends", trends.round(3), indexes=["city"])

# %% [markdown]
# ## RQ2 · Diwali effect
# For every year and city: mean daily PM2.5 / PM10 over the 7 days **before** Diwali (days −7…−1) and **after**
# (+1…+7). The **peak** is the highest daily mean on Diwali day or the day after (crackers burn late at night, so
# the worst 24 h often falls on day +1). **Recovery** = first day after the peak whose PM2.5 is back within 10 % of
# the pre-Diwali mean (">7" if it never gets there inside the window).

# %%
dw = city_day[city_day.days_from_diwali.between(-7, 7)].copy()
rows = []
for (c, y), g in dw.groupby(["city", "year"]):
    g = g.set_index("days_from_diwali").sort_index()
    pre = g.loc[-7:-1]
    if pre.pm25.count() < 4 or g.loc[0:1].pm25.count() == 0:
        continue
    pre_pm25, post_pm25 = pre.pm25.mean(), g.loc[1:7].pm25.mean()
    peak_day = g.loc[0:1].pm25.idxmax(); peak = g.loc[peak_day, "pm25"]
    rec = next((d for d in range(int(peak_day) + 1, 8) if d in g.index and g.loc[d, "pm25"] <= 1.1 * pre_pm25), None)
    rows.append({"city": c, "year": int(y), "pre_pm25": pre_pm25, "post_pm25": post_pm25, "peak_pm25": peak,
                 "peak_day": int(peak_day), "peak_jump": peak - pre_pm25, "peak_jump_pct": 100 * (peak / pre_pm25 - 1),
                 "pre_pm10": pre.pm10.mean(), "post_pm10": g.loc[1:7].pm10.mean(),
                 "peak_pm10": g.loc[0:1].pm10.max(),
                 "recovery_days": (rec - int(peak_day)) if rec is not None else None,
                 "recovered_within_7d": rec is not None, "is_focus": c in FOCUS})
diwali = pd.DataFrame(rows)
print(f"{len(diwali)} city-years with enough data")
foc = diwali[diwali.is_focus]
print(foc.pivot(index="year", columns="city", values="peak_jump_pct").round(0).to_string())
summary = (diwali.groupby("city").agg(years=("year", "count"), pre=("pre_pm25", "mean"), peak=("peak_pm25", "mean"),
                                      jump_pct=("peak_jump_pct", "median"),
                                      recovery_days_median=("recovery_days", "median"))
           .query("years >= 3").sort_values("jump_pct", ascending=False))
print("\nmedian Diwali jump by city (≥3 years):\n", summary.head(15).round(1).to_string())
print(f"\nAll city-years: median peak jump {diwali.peak_jump_pct.median():.0f}%, "
      f"recovered within 7 days in {diwali.recovered_within_7d.mean():.0%} of cases")

# %%
# Average Diwali curve for focus cities (PM2.5 relative to the pre-Diwali week) + Delhi hourly around Diwali night
rel = dw.merge(diwali[["city", "year", "pre_pm25"]], on=["city", "year"])
rel["rel"] = rel.pm25 / rel.pre_pm25
curve = rel[rel.city.isin(FOCUS)].groupby(["city", "days_from_diwali"]).rel.mean().unstack(0)
obs = spark.read.parquet(str(PROC / "observations_enriched"))
delhi_h = (obs.filter((F.col("city") == "Delhi") & F.col("days_from_diwali").between(-1, 2))
           .groupBy("year", "days_from_diwali", "hour").agg(F.avg("pm25").alias("pm25")).toPandas())
delhi_h["t"] = delhi_h.days_from_diwali * 24 + delhi_h.hour
fig, ax = plt.subplots(1, 2, figsize=(15, 4.5))
curve.plot(ax=ax[0], marker=".")
ax[0].axvline(0, c="k", lw=0.8); ax[0].axhline(1, c="gray", ls="--", lw=0.8)
ax[0].set_xlabel("days from Diwali"); ax[0].set_ylabel("PM2.5 / pre-Diwali mean")
ax[0].set_title("Diwali effect: PM2.5 relative to the week before (avg over years)")
for y, g in delhi_h.groupby("year"):
    g = g.sort_values("t"); ax[1].plot(g.t, g.pm25, label=str(y), lw=1)
ax[1].axvline(0, c="k", lw=0.8); ax[1].axvline(24, c="k", lw=0.8)
ax[1].set_xlabel("hours from Diwali midnight (0-24 = Diwali day)"); ax[1].set_ylabel("PM2.5 µg/m³")
ax[1].set_title("Delhi hourly PM2.5 around Diwali night"); ax[1].legend(fontsize=7, ncol=2)
save_fig(fig, "05_rq2_diwali"); plt.show()
to_mongo("diwali_effect", diwali.round(2), indexes=["city", "year"])

# %% [markdown]
# ## RQ3 · Lockdown natural experiment
# For each lockdown phase, the 2020 mean of each pollutant is compared with the mean over the **same calendar dates
# in 2018 and 2019**. Using the same dates removes the seasonal effect (March–May air is cleaner than winter anyway),
# so the difference is due to the lockdown (plus normal year-to-year weather noise).
#
# **Why NO2 drops most:** NO2 comes mainly from fuel burnt in vehicle engines and lives only hours in the air, so it
# follows traffic almost immediately. PM2.5 also has regional sources (biomass, dust, secondary aerosol formed over
# days) that did not stop. O3 often *rises*: less NO means less O3 destroyed by NO + O3 → NO2 ("titration").

# %%
lockdown = spark.read.parquet(str(path("staging") / "lockdown")).toPandas()
POLS = ["pm25", "pm10", "no2", "so2", "co", "o3"]
cd = city_day.set_index("date")
res = []
for ph in lockdown.itertuples():
    s, e = pd.Timestamp(ph.start_date), pd.Timestamp(ph.end_date)
    cur = city_day[(city_day.date >= s) & (city_day.date <= e)].groupby("city")[POLS].mean()
    base_parts = []
    for y in (2018, 2019):
        s2, e2 = s.replace(year=y), e.replace(year=y)
        base_parts.append(city_day[(city_day.date >= s2) & (city_day.date <= e2)].groupby("city")[POLS].mean())
    base = pd.concat(base_parts).groupby(level=0).mean()
    common = cur.index.intersection(base.index)
    for c in common:
        for p in POLS:
            if pd.notna(cur.loc[c, p]) and pd.notna(base.loc[c, p]) and base.loc[c, p] > 0:
                res.append({"phase": ph.phase, "city": c, "pollutant": p, "value_2020": cur.loc[c, p],
                            "baseline_2018_19": base.loc[c, p], "change_pct": 100 * (cur.loc[c, p] / base.loc[c, p] - 1),
                            "is_focus": c in FOCUS})
lock = pd.DataFrame(res)
nat = lock.groupby(["phase", "pollutant"]).change_pct.median().unstack().reindex(lockdown.phase)[POLS]
print("Median % change across cities vs 2018-19 baseline:\n", nat.round(1).to_string())
l1 = lock[(lock.phase == "Lockdown 1") & lock.is_focus].pivot(index="city", columns="pollutant", values="change_pct")[POLS]
print("\nLockdown 1, focus cities (% change):\n", l1.round(0).to_string())
fig, ax = plt.subplots(1, 2, figsize=(15, 4.5))
im = ax[0].imshow(l1.values, cmap="RdBu_r", vmin=-80, vmax=80, aspect="auto")
ax[0].set_xticks(range(len(POLS)), [p.upper() for p in POLS]); ax[0].set_yticks(range(len(l1)), l1.index)
for i in range(l1.shape[0]):
    for j in range(l1.shape[1]):
        if pd.notna(l1.values[i, j]):
            ax[0].text(j, i, f"{l1.values[i, j]:.0f}", ha="center", va="center", fontsize=8)
fig.colorbar(im, ax=ax[0], label="% change vs 2018-19")
ax[0].set_title("Lockdown 1 (25 Mar–14 Apr 2020) vs same dates 2018–19")
nat.T.plot.bar(ax=ax[1]); ax[1].axhline(0, c="k", lw=0.8)
ax[1].set_ylabel("median % change across cities"); ax[1].set_title("Change by phase and pollutant (all cities)")
save_fig(fig, "05_rq3_lockdown"); plt.show()
to_mongo("lockdown_effect", lock.round(2), indexes=["city", "phase", "pollutant"])

# %% [markdown]
# ## RQ4 · Weather effect on PM2.5 (focus cities, daily)
# Spearman rank correlation (robust to outliers and non-linear but monotonic relations), per city, plus binned means.
# Correlation ≠ causation: winter brings low temperature, low wind *and* a low boundary layer at the same time.

# %%
WX = ["precip_mm", "wind_kmh", "temp_c", "rh", "blh_m"]
w = city_day[city_day.city.isin(FOCUS)].dropna(subset=["pm25"])
corr = pd.DataFrame({c: w[w.city == c][["pm25"] + WX].corr(method="spearman")["pm25"][WX] for c in FOCUS}).T
corr["ALL"] = np.nan
corr = corr.drop(columns="ALL")
corr.loc["All focus cities"] = w[["pm25"] + WX].corr(method="spearman")["pm25"][WX]
print("Spearman correlation with daily PM2.5:\n", corr.round(2).to_string())
# Spark can compute the same (Pearson) at scale, e.g. on the hourly table:
sc = obs.filter("is_focus_city").agg(F.corr("pm25", "wind_kmh").alias("wind"), F.corr("pm25", "blh_m").alias("blh"),
                                     F.corr("pm25", "wx_temp_c").alias("temp"), F.count("pm25").alias("n")).collect()[0]
print(f"Spark Pearson corr on {sc['n']:,} focus-city hours: PM2.5 vs wind {sc['wind']:.3f}, "
      f"vs boundary-layer height {sc['blh']:.3f}, vs temperature {sc['temp']:.3f}")

fig, ax = plt.subplots(1, 4, figsize=(17, 4))
bins = {"wind_kmh": [0, 4, 6, 8, 10, 12, 15, 20, 40], "precip_mm": [-0.1, 0, 1, 5, 10, 20, 50, 300],
        "temp_c": list(range(10, 40, 3)), "blh_m": [0, 250, 500, 750, 1000, 1250, 1500, 2000, 3000]}
for a, (v, b) in zip(ax, bins.items()):
    g = w.assign(bin=pd.cut(w[v], b)).groupby(["bin", "city"], observed=True).pm25.mean().unstack()
    g.plot(ax=a, marker="o", legend=(v == "wind_kmh"))
    a.set_xticks(range(len(g))); a.set_xticklabels([str(i) for i in g.index], rotation=45, fontsize=7)
    a.set_title(f"PM2.5 vs {v}"); a.set_xlabel(v)
ax[0].set_ylabel("mean daily PM2.5 µg/m³"); ax[0].legend(fontsize=7)
save_fig(fig, "05_rq4_weather_bins"); plt.show()
wx_doc = corr.reset_index().rename(columns={"index": "city"})
to_mongo("weather_effect", wx_doc.round(3), indexes=["city"])

# %% [markdown]
# ## RQ5 · Stubble burning: Punjab + Haryana fires vs Delhi PM2.5
# Daily MODIS fire detections inside the Punjab/Haryana box vs Delhi's daily PM2.5, during the burning season
# (15 Oct – 30 Nov). Smoke needs time to travel ~200–400 km with the north-westerly winds, so we also correlate
# today's PM2.5 with fires 1, 2 and 3 days earlier (lag analysis).

# %%
dl = city_day[city_day.city == "Delhi"].set_index("date").sort_index()
dl = dl.asfreq("D")
season_mask = ((dl.index.month == 10) & (dl.index.day >= 15)) | (dl.index.month == 11)
lag_rows = []
for lag in range(0, 4):
    fires_lag = dl.fires_pb_hr.shift(lag)
    for scope, mask in [("burning season (15 Oct-30 Nov)", season_mask), ("all days", np.ones(len(dl), bool))]:
        d = pd.DataFrame({"pm25": dl.pm25, "fires": fires_lag})[mask].dropna()
        lag_rows.append({"lag_days": lag, "scope": scope, "n_days": len(d),
                         "pearson": d.pm25.corr(d.fires), "spearman": d.pm25.corr(d.fires, method="spearman")})
lagdf = pd.DataFrame(lag_rows)
print(lagdf.round(3).to_string(index=False))
yearly = (dl[season_mask].assign(year=lambda x: x.index.year)
          .groupby("year").agg(fires=("fires_pb_hr", "sum"), pm25=("pm25", "mean")))
print("\nBurning season totals per year:\n", yearly.round(1).to_string())
fig, ax = plt.subplots(1, 3, figsize=(17, 4.2))
s = lagdf[lagdf.scope.str.startswith("burning")]
ax[0].bar(s.lag_days, s.spearman, color="#DD8452"); ax[0].set_xlabel("lag (days): fires earlier than PM2.5")
ax[0].set_ylabel("Spearman r"); ax[0].set_title("Delhi PM2.5 vs Punjab/Haryana fires")
yr = 2019 if 2019 in yearly.index else yearly.index[-1]
sub = dl[(dl.index >= f"{yr}-10-01") & (dl.index <= f"{yr}-11-30")]
ax[1].bar(sub.index, sub.fires_pb_hr, color="#DD8452", alpha=0.6, label="fires (Punjab+Haryana)")
a2 = ax[1].twinx(); a2.plot(sub.index, sub.pm25, c="k", label="Delhi PM2.5"); a2.set_ylabel("PM2.5 µg/m³")
ax[1].set_title(f"Oct–Nov {yr}"); ax[1].tick_params(axis="x", rotation=45); ax[1].set_ylabel("fire detections/day")
ax[2].scatter(yearly.fires, yearly.pm25)
for y, r in yearly.iterrows():
    ax[2].annotate(str(y), (r.fires, r.pm25), fontsize=8)
ax[2].set_xlabel("season fire detections"); ax[2].set_ylabel("Delhi mean PM2.5 (15 Oct–30 Nov)")
ax[2].set_title("Per season: more fires, dirtier Delhi?")
save_fig(fig, "05_rq5_stubble"); plt.show()
to_mongo("stubble_lag", lagdf.round(4), indexes=["lag_days"])
to_mongo("stubble_season_yearly", yearly.reset_index().round(2), indexes=["year"])

# %% [markdown]
# ## RQ6 · Noise: day vs night, CPCB limits, festival months
# CPCB noise rules (2000) set limits by zone: Industrial 75/70, Commercial 65/55, Residential 55/45, Silence 50/40
# dB(A) for day/night. The data is a **monthly** Leq per station, so "festival spikes" can only be seen as the
# Diwali month vs the other months of the same year.

# %%
noise = spark.read.parquet(str(path("staging", "clean") / "noise")).toPandas()
ev = spark.read.parquet(str(path("staging") / "events")).toPandas()
ev["date"] = pd.to_datetime(ev["date"])
diwali_month = {d.year: d.month for d in ev[(ev.event == "Diwali") & (ev.event_type == "festival")].date}
noise["diwali_month"] = noise.apply(lambda r: diwali_month.get(r.year) == r.month, axis=1)
ns = (noise.groupby("city").agg(stations=("station_id", "nunique"), day_db=("day_db", "mean"),
                                night_db=("night_db", "mean"),
                                day_exceed=("day_db", lambda s: (s > noise.loc[s.index, "day_limit_db"]).mean()),
                                night_exceed=("night_db", lambda s: (s > noise.loc[s.index, "night_limit_db"]).mean()),
                                first_year=("year", "min"), last_year=("year", "max")))
print("Noise by city (monthly Leq averaged):\n", ns.round(2).to_string())
zone = (noise.groupby("zone_type").agg(day_db=("day_db", "mean"), night_db=("night_db", "mean"),
                                       day_limit=("day_limit_db", "first"), night_limit=("night_limit_db", "first")))
print("\nBy zone type:\n", zone.round(1).to_string())
# festival: Diwali month vs other months, same station + year
fest = (noise.groupby(["station_id", "city", "year", "diwali_month"])[["day_db", "night_db"]].mean()
        .unstack("diwali_month").dropna())
fest_delta = pd.DataFrame({"day_delta": fest[("day_db", True)] - fest[("day_db", False)],
                           "night_delta": fest[("night_db", True)] - fest[("night_db", False)]}).reset_index()
fd = fest_delta.groupby("city")[["day_delta", "night_delta"]].mean()
print("\nDiwali month minus other months (dB), per city:\n", fd.round(2).to_string())
fig, ax = plt.subplots(1, 3, figsize=(17, 4.2))
ns[["day_db", "night_db"]].plot.bar(ax=ax[0]); ax[0].set_ylabel("Leq dB(A)"); ax[0].set_title("Day vs night noise by city")
ax[0].set_ylim(40, 80)
zone[["day_db", "day_limit", "night_db", "night_limit"]].plot.bar(ax=ax[1], color=["#C44E52", "#F2B8B8", "#4C72B0", "#B8C8F2"])
ax[1].set_title("Measured vs CPCB limit by zone"); ax[1].set_ylim(30, 85)
fd.plot.bar(ax=ax[2]); ax[2].axhline(0, c="k", lw=0.8); ax[2].set_ylabel("dB difference")
ax[2].set_title("Diwali month vs rest of the year")
save_fig(fig, "05_rq6_noise"); plt.show()
to_mongo("noise_summary", ns.reset_index().round(3), indexes=["city"])
to_mongo("noise_diwali_delta", fd.reset_index().round(3), indexes=["city"])

# %% [markdown]
# ## RQ9 · Bengaluru: best and worst hours and areas to be outdoors
# Station × hour-of-day heatmap of PM2.5 (all years, all days). Rows sorted from cleanest to dirtiest station.

# %%
blr = (shd.filter(F.col("city") == "Bengaluru").groupBy("station_name", "hour")
       .agg((F.sum(F.col("pm25") * F.col("n_hours")) / F.sum(F.when(F.col("pm25").isNotNull(), F.col("n_hours")))).alias("pm25"),
            F.sum("n_hours").alias("n_hours")).toPandas())
hm = blr.pivot(index="station_name", columns="hour", values="pm25")
hm = hm[hm.notna().sum(axis=1) >= 20]
hm = hm.loc[hm.mean(axis=1).sort_values().index]
fig, ax = plt.subplots(figsize=(13, 0.38 * len(hm) + 2))
im = ax.imshow(hm.values, cmap="YlOrRd", aspect="auto")
ax.set_yticks(range(len(hm)), [s[:45] for s in hm.index], fontsize=8); ax.set_xticks(range(24))
ax.set_xlabel("hour of day (IST)"); fig.colorbar(im, label="mean PM2.5 µg/m³")
ax.set_title("Bengaluru: PM2.5 by station and hour of day")
save_fig(fig, "05_rq9_bengaluru_heatmap"); plt.show()
city_curve = hm.mean(axis=0)
print("Bengaluru best hours:", list(city_curve.nsmallest(4).index), "| worst hours:", list(city_curve.nlargest(4).index))
print("cleanest stations:\n", hm.mean(axis=1).head(5).round(1).to_string())
print("dirtiest stations:\n", hm.mean(axis=1).tail(5).round(1).to_string())
to_mongo("bengaluru_hourly", blr.round(2), indexes=["station_name", "hour"])
