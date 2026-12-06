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
# # 09 · Findings — the final charts for the README and report
#
# **What this stage does.** Re-draws the six most important results as clean, report-ready figures
# (`reports/figures/fig1_…fig6_…png`) and prints the one-line finding for each, computed from the stored results.
#
# **Inputs:** MongoDB results (written by 05–08) and `data/processed/agg/*`. **Outputs:** `reports/figures/fig*.png`,
# `reports/findings.json` (numbers quoted in the README).
#
# **Why a separate notebook.** Analysis notebooks are exploratory and long. The report needs a few charts with consistent
# styling, and the numbers quoted in the text must come from the data — not be typed by hand.

# %%
import json

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import load_config, mongo_db, path, save_fig

spark = get_spark("09_findings")
db = mongo_db()
cfg = load_config()
FOCUS = list(cfg["focus_cities"])
AGG = path("processed", "agg")
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.alpha": 0.25, "font.size": 10})
COL = dict(zip(FOCUS, ["#C44E52", "#4C72B0", "#55A868", "#8172B2", "#DD8452", "#937860", "#DA8BC3"]))
findings = {}


def mdf(name, q=None, proj=None):
    return pd.DataFrame(list(db[name].find(q or {}, {"_id": 0, **(proj or {})})))


# %% [markdown]
# ## Fig 1 · Where is the air worst? City ranking (focus cities highlighted)

# %%
rank = mdf("city_rankings").sort_values("pm25", ascending=False)
top = pd.concat([rank.head(15), rank[rank.city.isin(FOCUS) & ~rank.city.isin(rank.head(15).city)]]).drop_duplicates("city")
top = top.sort_values("pm25")
fig, ax = plt.subplots(figsize=(8, 7))
ax.barh(top.city, top.pm25, color=[COL.get(c, "#BBBBBB") for c in top.city])
ax.axvline(40, ls="--", c="k", lw=0.8); ax.text(41, 0, "NAAQS annual limit 40", fontsize=8)
ax.set_xlabel("mean PM2.5 µg/m³ (mean of annual means)")
ax.set_title(f"Most polluted Indian cities, 2015–2025 (≥ {cfg['ranking']['min_years']} years of data; focus cities in colour)", fontsize=9.5)
save_fig(fig, "fig1_city_ranking"); plt.show()
w = rank.iloc[0]
findings["worst_city"] = {"city": w.city, "pm25": round(w.pm25, 1)}
findings["cities_ranked"] = int(len(rank))
findings["focus_rank"] = {r.city: int(r["rank"]) for _, r in rank[rank.city.isin(FOCUS)].iterrows()}
print(f"Worst city: {w.city} ({w.pm25:.0f} µg/m³); focus-city ranks: {findings['focus_rank']}")

# %% [markdown]
# ## Fig 2 · When is it worst? Hour of day × month (Delhi vs Bengaluru)

# %%
obs = spark.read.parquet(str(path("processed") / "observations_enriched"))
hm = (obs.filter(F.col("city").isin("Delhi", "Bengaluru")).groupBy("city", "month", "hour")
      .agg(F.avg("pm25").alias("pm25")).toPandas())
fig, axes = plt.subplots(1, 2, figsize=(14, 4.3))
for ax, c in zip(axes, ["Delhi", "Bengaluru"]):
    m = hm[hm.city == c].pivot(index="month", columns="hour", values="pm25")
    im = ax.imshow(m.values, aspect="auto", cmap="magma_r", vmin=0, vmax=np.nanpercentile(hm.pm25, 98))
    ax.set_yticks(range(12), ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"])
    ax.set_xticks(range(0, 24, 3)); ax.set_xlabel("hour of day (IST)"); ax.set_title(f"{c}: mean PM2.5"); ax.grid(False)
fig.colorbar(im, ax=axes, label="µg/m³")
save_fig(fig, "fig2_hour_month_heatmap"); plt.show()
d = hm[hm.city == "Delhi"]
worst = d.loc[d.pm25.idxmax()]; best = d.loc[d.pm25.idxmin()]
findings["delhi_worst_cell"] = {"month": int(worst.month), "hour": int(worst.hour), "pm25": round(worst.pm25, 0)}
findings["delhi_best_cell"] = {"month": int(best.month), "hour": int(best.hour), "pm25": round(best.pm25, 0)}
print("Delhi worst month/hour:", findings["delhi_worst_cell"], "best:", findings["delhi_best_cell"])

# %% [markdown]
# ## Fig 3 · Diwali: PM2.5 around the festival (focus cities, mean over years)

# %%
cd = spark.read.parquet(str(AGG / "city_day")).filter(F.col("days_from_diwali").between(-7, 7) & F.col("city").isin(FOCUS)) \
    .select("city", "year", "days_from_diwali", "pm25").toPandas()
dw = mdf("diwali_effect")
fig, ax = plt.subplots(figsize=(9, 4.5))
for c in FOCUS:
    g = cd[cd.city == c].groupby("days_from_diwali").pm25.mean()
    ax.plot(g.index, g.values, marker="o", ms=3, c=COL[c], label=c)
ax.axvline(0, c="k", lw=0.8); ax.set_xlabel("days from Diwali"); ax.set_ylabel("daily mean PM2.5 µg/m³")
ax.set_title("PM2.5 in the week before and after Diwali (average of all years)"); ax.legend(fontsize=8, ncol=2)
save_fig(fig, "fig3_diwali"); plt.show()
fd = dw[dw.is_focus]
findings["diwali_median_jump_pct_focus"] = round(float(fd.peak_jump_pct.median()), 0)
findings["diwali_median_jump_pct_all"] = round(float(dw.peak_jump_pct.median()), 0)
findings["diwali_recovered_within_7d_share"] = round(float(dw.recovered_within_7d.mean()), 2)
findings["diwali_max"] = dw.sort_values("peak_pm25", ascending=False).iloc[0][["city", "year", "peak_pm25"]].to_dict()
print(findings["diwali_median_jump_pct_focus"], findings["diwali_max"])

# %% [markdown]
# ## Fig 4 · Lockdown 1: % change vs the same dates in 2018–19

# %%
lk = mdf("lockdown_effect", {"phase": "Lockdown 1"})
med = lk.groupby("pollutant").change_pct.median().reindex(["no2", "co", "pm10", "pm25", "so2", "o3"])
fig, ax = plt.subplots(figsize=(8, 4))
ax.bar([p.upper() for p in med.index], med.values, color=["#C44E52" if v < 0 else "#4C72B0" for v in med.values])
for i, v in enumerate(med.values):
    ax.text(i, v / 2, f"{v:.0f}%", ha="center", va="center", fontsize=10, color="white", fontweight="bold")  # inside the bar
ax.axhline(0, c="k", lw=0.8); ax.set_ylabel("median % change across cities")
ax.set_title(f"Lockdown 1 (25 Mar–14 Apr 2020) vs 2018–19, {lk.city.nunique()} cities")
save_fig(fig, "fig4_lockdown"); plt.show()
findings["lockdown1_median_change_pct"] = {k: round(float(v), 0) for k, v in med.items()}
print(findings["lockdown1_median_change_pct"])

# %% [markdown]
# ## Fig 5 · Stubble burning and Delhi

# %%
lag = mdf("stubble_lag")
yearly = mdf("stubble_season_yearly")
fig, ax = plt.subplots(1, 2, figsize=(13, 4.2))
s = lag[lag.scope.str.startswith("burning")]
ax[0].bar(s.lag_days, s.spearman, color="#DD8452")
ax[0].set_xlabel("fires measured this many days earlier"); ax[0].set_ylabel("Spearman r with Delhi PM2.5")
ax[0].set_title("Burning season: fires (Punjab+Haryana) vs Delhi PM2.5")
ax[1].scatter(yearly.fires, yearly.pm25, c="#C44E52")
for r in yearly.itertuples():
    ax[1].annotate(str(r.year), (r.fires, r.pm25), fontsize=8, xytext=(3, 3), textcoords="offset points")
ax[1].set_xlabel("fire detections, 15 Oct–30 Nov"); ax[1].set_ylabel("Delhi mean PM2.5 in that period")
ax[1].set_title("Year by year")
save_fig(fig, "fig5_stubble"); plt.show()
best_lag = s.sort_values("spearman", ascending=False).iloc[0]
findings["stubble_best_lag"] = {"lag_days": int(best_lag.lag_days), "spearman": round(float(best_lag.spearman), 2)}
print(findings["stubble_best_lag"])

# %% [markdown]
# ## Fig 6 · Bengaluru: station × hour

# %%
blr = mdf("bengaluru_hourly")
hmb = blr.pivot(index="station_name", columns="hour", values="pm25")
hmb = hmb[hmb.notna().sum(axis=1) >= 20]
hmb = hmb.loc[hmb.mean(axis=1).sort_values().index]
fig, ax = plt.subplots(figsize=(12, 0.32 * len(hmb) + 1.8))
im = ax.imshow(hmb.values, aspect="auto", cmap="YlOrRd"); ax.grid(False)
ax.set_yticks(range(len(hmb)), [s[:40] for s in hmb.index], fontsize=8); ax.set_xticks(range(24))
ax.set_xlabel("hour of day (IST)"); fig.colorbar(im, label="PM2.5 µg/m³")
ax.set_title("Bengaluru: when and where is the air cleanest? (cleanest station at top)")
save_fig(fig, "fig6_bengaluru"); plt.show()
curve = hmb.mean()
findings["bengaluru"] = {"best_hours": [int(h) for h in curve.nsmallest(3).index],
                         "worst_hours": [int(h) for h in curve.nlargest(3).index],
                         "cleanest_station": hmb.index[0], "dirtiest_station": hmb.index[-1],
                         "stations": int(len(hmb))}
print(findings["bengaluru"])

# %% [markdown]
# ## Other numbers for the README (model, clusters, weather, noise, benchmark)

# %%
mm = mdf("model_metrics")
findings["model"] = mm[["model", "MAE", "RMSE", "R2", "MAE_vs_baseline_pct"]].round(2).to_dict("records")
cs = mdf("cluster_summary")
findings["clusters"] = cs[["name", "n", "pm25", "no2", "top_cities"]].round(1).to_dict("records")
we = mdf("weather_effect")
findings["weather_all_focus"] = we[we.city == "All focus cities"].drop(columns="city").round(2).to_dict("records")
ns = mdf("noise_summary")
findings["noise"] = ns[["city", "day_db", "night_db", "day_exceed", "night_exceed"]].round(2).to_dict("records")
bm = mdf("benchmarks")
findings["benchmark"] = bm.drop(columns=[c for c in ["peak_bytes"] if c in bm]).round(3).to_dict("records")
(path("figures").parent / "findings.json").write_text(json.dumps(findings, indent=2, default=str))
print(json.dumps(findings, indent=2, default=str)[:4000])
