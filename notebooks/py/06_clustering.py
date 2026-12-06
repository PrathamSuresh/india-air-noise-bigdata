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
# # 06 · Clustering stations by their pollution "fingerprint" (Spark MLlib K-Means)
#
# **What this stage does.** Builds one profile vector per station and groups similar stations with K-Means.
#
# Profile features (per station, stations with ≥ 365 valid PM2.5 days):
# * **Daily curve shape** – mean PM2.5 at each of 24 hours divided by the station's own mean (so the *shape*, not the
#   level, is compared: a night-time peak vs a rush-hour peak).
# * **NO2 daily curve shape** – same for NO2, 8 three-hour blocks (traffic signature).
# * **Seasonal amplitude** – (highest monthly mean − lowest monthly mean) / annual mean, and winter / monsoon ratio.
# * **Pollutant mix and level** – log of mean PM2.5, PM10, NO2, SO2, CO, O3 and the ratio PM2.5/PM10.
#
# Missing features (e.g. a station without an SO2 analyser) are filled with the median of all stations, then all
# features are standardised (mean 0, sd 1) so no single unit dominates the distance.
#
# **Choosing K:** run K = 2…10, look at the **elbow** of the within-cluster sum of squares (WSSSE) and at the
# **silhouette** score (how much closer each station is to its own cluster than to the next one; −1…1, higher is
# better). We take the K with the best silhouette among K ≥ 3 (K = 2 nearly always "wins" by splitting clean vs dirty,
# which is not informative).
#
# **Inputs:** `agg/station_hour_dow`, `agg/station_day`, `processed/stations`.
# **Outputs:** `reports/figures/06_*.png`, `06_clusters_map.html`, MongoDB `station_clusters`, `cluster_summary`.

# %%
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import path, save_fig, to_mongo

spark = get_spark("06_clustering")
AGG, PROC = path("processed", "agg"), path("processed")
shd = spark.read.parquet(str(AGG / "station_hour_dow"))
sday = spark.read.parquet(str(AGG / "station_day")).filter("n_hours_pm25 >= 16")
stations = spark.read.parquet(str(PROC / "stations"))

# %% [markdown]
# ## 1 · Build station profiles (Spark)

# %%
valid = sday.groupBy("station_id").agg(F.count("*").alias("valid_days")).filter("valid_days >= 365")
# hourly curve (weighted by hours behind each station x hour x dow cell)
hourly = (shd.groupBy("station_id", "hour")
          .agg((F.sum(F.col("pm25") * F.col("n_hours")) / F.sum(F.when(F.col("pm25").isNotNull(), F.col("n_hours")))).alias("pm25"),
               (F.sum(F.col("no2") * F.col("n_hours")) / F.sum(F.when(F.col("no2").isNotNull(), F.col("n_hours")))).alias("no2")))
pm_curve = hourly.groupBy("station_id").pivot("hour", list(range(24))).agg(F.first("pm25"))
pm_curve = pm_curve.select("station_id", *[F.col(str(h)).alias(f"pm_h{h:02d}") for h in range(24)])
no2_blocks = (hourly.withColumn("blk", (F.col("hour") / 3).cast("int")).groupBy("station_id", "blk").agg(F.avg("no2").alias("no2"))
              .groupBy("station_id").pivot("blk", list(range(8))).agg(F.first("no2")))
no2_blocks = no2_blocks.select("station_id", *[F.col(str(b)).alias(f"no2_b{b}") for b in range(8)])
monthly = sday.groupBy("station_id", "month").agg(F.avg("pm25").alias("m"))
seas = (monthly.groupBy("station_id")
        .agg(((F.max("m") - F.min("m")) / F.avg("m")).alias("season_amplitude"),
             (F.avg(F.when(F.col("month").isin(12, 1, 2), F.col("m"))) /
              F.avg(F.when(F.col("month").isin(6, 7, 8, 9), F.col("m")))).alias("winter_monsoon_ratio")))
mix = sday.groupBy("station_id").agg(*[F.avg(p).alias(f"mean_{p}") for p in ["pm25", "pm10", "no2", "so2", "co", "o3"]])
prof = (valid.join(pm_curve, "station_id").join(no2_blocks, "station_id", "left").join(seas, "station_id", "left")
        .join(mix, "station_id", "left")
        .join(stations.select("station_id", "station_name", "city", "state", "lat", "lon"), "station_id", "left"))
pdf = prof.toPandas()   # one row per station (a few hundred rows): safe
print(f"{len(pdf)} stations with >= 365 valid days")

# %%
# Feature engineering in pandas on the small profile table
X = pd.DataFrame({"station_id": pdf.station_id})
pm_cols = [f"pm_h{h:02d}" for h in range(24)]
X[pm_cols] = pdf[pm_cols].div(pdf[pm_cols].mean(axis=1), axis=0)
no2_cols = [f"no2_b{b}" for b in range(8)]
X[no2_cols] = pdf[no2_cols].div(pdf[no2_cols].mean(axis=1), axis=0)
X["season_amplitude"] = pdf.season_amplitude
X["winter_monsoon_ratio"] = np.log(pdf.winter_monsoon_ratio.clip(lower=0.1))
for p in ["pm25", "pm10", "no2", "so2", "co", "o3"]:
    X[f"log_{p}"] = np.log1p(pdf[f"mean_{p}"])
X["pm25_pm10_ratio"] = (pdf.mean_pm25 / pdf.mean_pm10).clip(upper=1.5)
FEATS = [c for c in X.columns if c != "station_id"]
missing = X[FEATS].isna().mean().sort_values(ascending=False)
print("share missing before median fill:\n", missing[missing > 0].round(2).to_string())
X[FEATS] = X[FEATS].fillna(X[FEATS].median())
feat_sdf = spark.createDataFrame(X)

# %% [markdown]
# ## 2 · Choose K: elbow (WSSSE) and silhouette

# %%
assembler = VectorAssembler(inputCols=FEATS, outputCol="raw")
scaler = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
prep = Pipeline(stages=[assembler, scaler]).fit(feat_sdf)
data = prep.transform(feat_sdf).select("station_id", "features").cache()
evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette", distanceMeasure="squaredEuclidean")
scores = []
for k in range(2, 11):
    model = KMeans(k=k, seed=42, featuresCol="features", maxIter=50).fit(data)
    sil = evaluator.evaluate(model.transform(data))
    scores.append({"k": k, "wssse": model.summary.trainingCost, "silhouette": sil})
    print(f"K={k:2d}  WSSSE={model.summary.trainingCost:9.1f}  silhouette={sil:.3f}")
scores = pd.DataFrame(scores)
K = int(scores[scores.k >= 3].sort_values("silhouette", ascending=False).k.iloc[0])
print("chosen K =", K)
fig, ax = plt.subplots(1, 2, figsize=(11, 3.8))
ax[0].plot(scores.k, scores.wssse, marker="o"); ax[0].set_title("Elbow: within-cluster sum of squares"); ax[0].set_xlabel("K")
ax[1].plot(scores.k, scores.silhouette, marker="o", c="#C44E52"); ax[1].axvline(K, ls="--", c="gray")
ax[1].set_title("Silhouette (higher = better separated)"); ax[1].set_xlabel("K")
save_fig(fig, "06_choose_k"); plt.show()

# %% [markdown]
# ## 3 · Final model and cluster names
# Names are given from the cluster centres in real units (not standardised), compared with the all-station median:
# * high NO2 and a strong morning/evening NO2 peak → **traffic hotspot**
# * high SO2 or CO → **industrial**
# * low PM2.5 and small winter/monsoon ratio → **cleaner (mostly southern / coastal)**
# * very high PM2.5 with a big winter peak → **high PM, winter smog (mostly Indo-Gangetic)**
# * otherwise → **moderate urban background**
# Names describe the *profile*; the geography in brackets is only "mostly" — e.g. the winter-smog cluster also holds
# Mumbai/Thane hotspots. The state make-up of each cluster is printed below so the label can be checked.

# %%
model = KMeans(k=K, seed=42, featuresCol="features", maxIter=100).fit(data)
assign = model.transform(data).select("station_id", F.col("prediction").alias("cluster")).toPandas()
res = pdf.merge(assign, on="station_id")
res["evening_no2_peak"] = res.no2_b6 / res[no2_cols].mean(axis=1)  # 18-21 h block vs daily mean
centres = res.groupby("cluster").agg(n=("station_id", "count"), pm25=("mean_pm25", "mean"), pm10=("mean_pm10", "mean"),
                                     no2=("mean_no2", "mean"), so2=("mean_so2", "mean"), co=("mean_co", "mean"),
                                     o3=("mean_o3", "mean"), season_amp=("season_amplitude", "mean"),
                                     winter_monsoon=("winter_monsoon_ratio", "mean"),
                                     evening_no2_peak=("evening_no2_peak", "mean"),
                                     top_cities=("city", lambda s: ", ".join(s.value_counts().head(4).index)))
med = res[["mean_pm25", "mean_no2", "mean_so2", "mean_co"]].median()


def name_cluster(r):
    if r.pm25 > 1.4 * med.mean_pm25 and r.winter_monsoon > 2.5:
        return "high PM, winter smog (mostly Indo-Gangetic)"
    if r.so2 > 1.5 * med.mean_so2 or r.co > 1.5 * med.mean_co:
        return "industrial"
    if r.no2 > 1.3 * med.mean_no2:
        return "traffic hotspot"
    if r.pm25 < 0.8 * med.mean_pm25:
        return "cleaner (mostly southern / coastal)"
    return "moderate urban background"


centres["name"] = centres.apply(name_cluster, axis=1)
# make names unique if two clusters got the same label
dup = centres.groupby("name").cumcount()
centres.loc[dup > 0, "name"] = centres.loc[dup > 0, "name"] + " (" + (dup[dup > 0] + 1).astype(str) + ")"
res = res.merge(centres[["name"]].rename(columns={"name": "cluster_name"}), left_on="cluster", right_index=True)
print(centres.round(2).to_string())
print("\nTop states per cluster (share of the cluster's stations):")
print((res.groupby("cluster_name").state.value_counts(normalize=True).groupby(level=0).head(5) * 100).round(0).to_string())

# %%
fig, ax = plt.subplots(1, 2, figsize=(15, 4.5))
for c, g in res.groupby("cluster_name"):
    curve = g[pm_cols].div(g[pm_cols].mean(axis=1), axis=0).mean()
    ax[0].plot(range(24), curve.values, label=f"{c} (n={len(g)})")
    ax[1].scatter(g.mean_no2, g.mean_pm25, label=c, s=14, alpha=0.7)
ax[0].set_title("Cluster daily PM2.5 shape (1 = station mean)"); ax[0].set_xlabel("hour"); ax[0].legend(fontsize=8)
ax[1].set_xlabel("mean NO2 µg/m³"); ax[1].set_ylabel("mean PM2.5 µg/m³"); ax[1].set_title("Stations by cluster")
save_fig(fig, "06_cluster_profiles"); plt.show()

# %% [markdown]
# ## 4 · Map (matplotlib → PNG for the report, folium → interactive HTML)

# %%
import folium

m = res.dropna(subset=["lat", "lon"])
print(f"{len(m)} of {len(res)} clustered stations have coordinates")
names = sorted(m.cluster_name.unique())
fig, ax = plt.subplots(figsize=(9, 10))
for i, n in enumerate(names):
    g = m[m.cluster_name == n]
    ax.scatter(g.lon, g.lat, s=22, alpha=0.8, label=f"{n} ({len(g)})", c=f"C{i}", edgecolors="white", linewidths=0.3)
for c, xy in {"Delhi": (77.21, 28.61), "Mumbai": (72.88, 19.08), "Bengaluru": (77.59, 12.97), "Chennai": (80.27, 13.08),
              "Kolkata": (88.36, 22.57), "Hyderabad": (78.49, 17.39), "Lucknow": (80.95, 26.85)}.items():
    ax.annotate(c, xy, fontsize=9, fontweight="bold", xytext=(4, 4), textcoords="offset points")
ax.set_xlim(67, 98); ax.set_ylim(6, 36); ax.set_aspect("equal")
ax.set_xlabel("longitude"); ax.set_ylabel("latitude"); ax.legend(loc="lower left", fontsize=8)
ax.set_title(f"CPCB stations coloured by K-Means cluster (K={K})")
save_fig(fig, "06_clusters_map"); plt.show()
palette = ["red", "blue", "green", "purple", "orange", "darkred", "cadetblue", "black", "pink", "gray"]
colour = {n: palette[i % len(palette)] for i, n in enumerate(sorted(m.cluster_name.unique()))}
fmap = folium.Map(location=[22.5, 79], zoom_start=5, tiles="cartodbpositron")
for r in m.itertuples():
    folium.CircleMarker([r.lat, r.lon], radius=5, color=colour[r.cluster_name], fill=True, fill_opacity=0.8,
                        popup=f"{r.station_name}<br>{r.city}<br>{r.cluster_name}<br>PM2.5 {r.mean_pm25:.0f}").add_to(fmap)
legend = "".join(f"<div><span style='color:{c}'>●</span> {n}</div>" for n, c in colour.items())
fmap.get_root().html.add_child(folium.Element(
    f"<div style='position:fixed;bottom:20px;left:20px;background:white;padding:8px;z-index:999;font-size:12px'>{legend}</div>"))
fmap.save(str(path("figures") / "06_clusters_map.html"))
print("saved reports/figures/06_clusters_map.html")

# %%
keep = ["station_id", "station_name", "city", "state", "lat", "lon", "cluster", "cluster_name", "mean_pm25", "mean_pm10",
        "mean_no2", "mean_so2", "mean_co", "mean_o3", "season_amplitude", "winter_monsoon_ratio", "valid_days"]
to_mongo("station_clusters", res[keep].round(3), indexes=["station_id", "cluster_name", "city"])
to_mongo("cluster_summary", centres.reset_index().round(3).assign(k=K), indexes=["cluster"])
to_mongo("cluster_k_selection", scores.round(4))
res[keep].to_csv(path("processed") / "station_clusters.csv", index=False)
res.groupby(["cluster_name", "city"]).size().unstack(0).fillna(0).astype(int).loc[
    lambda d: d.index.isin(["Delhi", "Mumbai", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Lucknow"])]
