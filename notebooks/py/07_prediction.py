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
# # 07 · Predicting tomorrow's mean PM2.5 per station (Spark MLlib)
#
# **What this stage does.** For every focus-city station and day *t*, predict the daily mean PM2.5 of day *t + 1*.
#
# Features (all known at the end of day *t*):
# * **lags** of PM2.5: today, 1, 2, 3 and 7 days ago; **rolling means** over the last 3, 7 and 14 days;
# * today's PM10, NO2, CO, O3 at the station;
# * today's **weather** in the city (temperature, humidity, rain, wind, boundary-layer height);
# * **fires** in Punjab + Haryana today and yesterday;
# * **calendar** of the target day (month, day of week, holiday/festival, days from Diwali) — known in advance.
#
# Models: `GBTRegressor` (gradient-boosted trees) and `RandomForestRegressor`, compared with the naive
# **"tomorrow = today"** baseline (persistence). Metrics: MAE and RMSE on the test period.
#
# **Split by time, not randomly:** train on target days ≤ 2022-12-31, test on 2023 onward. Pollution today is very
# similar to yesterday; with a random split the model would see 14 March in training and be tested on 15 March —
# it would effectively copy the answer from a neighbour day and look far better than it would be in real use, where
# the future is never available. A time split mimics real forecasting.
#
# **Inputs:** `agg/station_day`. **Outputs:** `reports/figures/07_*.png`; MongoDB `model_metrics`, `predictions`.

# %%
import time

import matplotlib.pyplot as plt
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import load_config, path, save_fig, to_mongo

spark = get_spark("07_prediction")
cfg = load_config()
FOCUS = list(cfg["focus_cities"])
TRAIN_END = cfg["model"]["train_end"]
sday = (spark.read.parquet(str(path("processed", "agg") / "station_day"))
        .filter(F.col("city").isin(FOCUS))
        # an invalid day (< 16 h of data) is treated as missing, not as a low value
        .withColumn("pm25", F.when(F.col("n_hours_pm25") >= 16, F.col("pm25"))))

# %% [markdown]
# ## 1 · Build lag and rolling features with window functions
# `lag(x, k)` over a window partitioned by station and ordered by date gives the value k rows back. Because a station
# can skip days, each lag is accepted only if it is exactly k calendar days back (otherwise NULL).

# %%
w = Window.partitionBy("station_id").orderBy("date")
days = F.col("date").cast("timestamp").cast("long") / 86400


def lag_exact(col, k):
    return F.when((days - F.lag(days, k).over(w)) == k, F.lag(col, k).over(w))


def roll(col, n):  # mean of the last n calendar days including today (by range, so gaps are respected)
    wr = Window.partitionBy("station_id").orderBy(days).rangeBetween(-(n - 1), 0)
    return F.avg(col).over(wr)


wn = Window.partitionBy("station_id").orderBy(days)
nxt = Window.partitionBy("station_id").orderBy(days).rangeBetween(1, 1)   # exactly tomorrow
feat = (sday
        .withColumn("label", F.first("pm25").over(nxt))                    # tomorrow's PM2.5
        .withColumn("pm25_lag0", F.col("pm25"))
        .withColumn("pm25_lag1", lag_exact("pm25", 1)).withColumn("pm25_lag2", lag_exact("pm25", 2))
        .withColumn("pm25_lag3", lag_exact("pm25", 3)).withColumn("pm25_lag7", lag_exact("pm25", 7))
        .withColumn("pm25_roll3", roll("pm25", 3)).withColumn("pm25_roll7", roll("pm25", 7))
        .withColumn("pm25_roll14", roll("pm25", 14))
        .withColumn("fires_lag1", lag_exact("fires_pb_hr", 1))
        .withColumn("target_date", F.date_add("date", 1)))
# Calendar of the TARGET day (known in advance)
events = spark.read.parquet(str(path("staging") / "events"))
cal = events.groupBy(F.col("date").alias("target_date")).agg(
    F.max(F.when(F.col("event_type") == "festival", 1).otherwise(0)).alias("t_festival"), F.lit(1).alias("t_holiday"))
diwali = events.filter("event = 'Diwali' AND event_type = 'festival'").select(F.year("date").alias("ty"), F.col("date").alias("dw"))
feat = (feat.join(F.broadcast(cal), "target_date", "left").fillna({"t_festival": 0, "t_holiday": 0})
        .withColumn("ty", F.year("target_date")).join(F.broadcast(diwali), "ty", "left")
        .withColumn("t_days_from_diwali", F.datediff("target_date", "dw"))
        .withColumn("t_month", F.month("target_date")).withColumn("t_dow", F.dayofweek("target_date"))
        .withColumn("city_idx", F.array_position(F.array(*[F.lit(c) for c in FOCUS]), F.col("city")).cast("double"))
        .drop("ty", "dw"))
FEATURES = ["pm25_lag0", "pm25_lag1", "pm25_lag2", "pm25_lag3", "pm25_lag7", "pm25_roll3", "pm25_roll7", "pm25_roll14",
            "pm10", "no2", "co", "o3", "temp_c", "rh", "precip_mm", "wind_kmh", "blh_m",
            "fires_pb_hr", "fires_lag1", "t_month", "t_dow", "t_festival", "t_holiday", "t_days_from_diwali", "city_idx"]
# Must have: today's value, yesterday's value, and the label. Other missing features get -1: trees can split it off.
data = (feat.filter(F.col("label").isNotNull() & F.col("pm25_lag0").isNotNull() & F.col("pm25_lag1").isNotNull())
        .fillna(-1.0, subset=FEATURES)
        .select("station_id", "city", "date", "target_date", "label", *FEATURES)
        .withColumn("is_train", F.col("target_date") <= F.lit(TRAIN_END).cast("date")))
data = data.repartition(16).cache()
n_tr, n_te = data.filter("is_train").count(), data.filter("NOT is_train").count()
print(f"train rows {n_tr:,} (target ≤ {TRAIN_END}), test rows {n_te:,}")
data.groupBy("city").agg(F.count("*").alias("rows"), F.countDistinct("station_id").alias("stations"),
                         F.min("date"), F.max("date")).orderBy("city").show()

# %% [markdown]
# ## 2 · Train and evaluate

# %%
train, test = data.filter("is_train"), data.filter("NOT is_train")
assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")
models = {
    "GBTRegressor": GBTRegressor(featuresCol="features", labelCol="label", maxIter=80, maxDepth=6, stepSize=0.1,
                                 subsamplingRate=0.8, seed=42),
    "RandomForestRegressor": RandomForestRegressor(featuresCol="features", labelCol="label", numTrees=80, maxDepth=10,
                                                   subsamplingRate=0.8, seed=42),
}
mae = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="mae")
rmse = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse")
r2 = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="r2")
results, fitted, preds = [], {}, {}
base = test.withColumn("prediction", F.col("pm25_lag0"))
results.append({"model": "Baseline: tomorrow = today", "MAE": mae.evaluate(base), "RMSE": rmse.evaluate(base),
                "R2": r2.evaluate(base), "train_seconds": 0.0})
for name, est in models.items():
    t0 = time.time()
    pipe = Pipeline(stages=[assembler, est]).fit(train)
    secs = time.time() - t0
    p = pipe.transform(test).cache()
    fitted[name], preds[name] = pipe, p
    results.append({"model": name, "MAE": mae.evaluate(p), "RMSE": rmse.evaluate(p), "R2": r2.evaluate(p),
                    "train_seconds": secs})
    print(f"{name}: trained in {secs:.0f}s")
res = pd.DataFrame(results)
b = res.iloc[0]
res["MAE_vs_baseline_pct"] = 100 * (res.MAE / b.MAE - 1)
res["RMSE_vs_baseline_pct"] = 100 * (res.RMSE / b.RMSE - 1)
print(res.round(3).to_string(index=False))

# %%
best = res.iloc[1:].sort_values("MAE").model.iloc[0]
bp = preds[best]
per_city = (bp.groupBy("city").agg(F.avg(F.abs(F.col("prediction") - F.col("label"))).alias("MAE_model"),
                                   F.avg(F.abs(F.col("pm25_lag0") - F.col("label"))).alias("MAE_baseline"),
                                   F.sqrt(F.avg((F.col("prediction") - F.col("label")) ** 2)).alias("RMSE_model"),
                                   F.sqrt(F.avg((F.col("pm25_lag0") - F.col("label")) ** 2)).alias("RMSE_baseline"),
                                   F.count("*").alias("n")).orderBy("city").toPandas())
print(f"Best model: {best}\n", per_city.round(2).to_string(index=False))
imp = pd.Series(fitted[best].stages[-1].featureImportances.toArray(), index=FEATURES).sort_values()

fig, ax = plt.subplots(1, 3, figsize=(18, 4.5))
imp.tail(15).plot.barh(ax=ax[0], color="#4C72B0"); ax[0].set_title(f"{best}: feature importance (top 15)")
pc = per_city.set_index("city")[["MAE_baseline", "MAE_model"]]
pc.plot.bar(ax=ax[1], color=["#AAAAAA", "#C44E52"]); ax[1].set_ylabel("MAE µg/m³"); ax[1].set_title("Test MAE by city")
# one busy Delhi station through the 2023-24 winter
sid = (bp.filter("city = 'Delhi'").groupBy("station_id").count().orderBy(F.desc("count")).first()["station_id"])
ts = (bp.filter((F.col("station_id") == sid) & F.col("target_date").between("2023-10-01", "2024-02-29"))
      .select("target_date", "label", "prediction", "pm25_lag0").orderBy("target_date").toPandas())
ax[2].plot(ts.target_date, ts.label, c="k", lw=1.2, label="actual")
ax[2].plot(ts.target_date, ts.prediction, c="#C44E52", lw=1, label=best)
ax[2].plot(ts.target_date, ts.pm25_lag0, c="gray", lw=0.8, ls="--", label="baseline (today)")
ax[2].set_title(f"Delhi station {sid}: next-day PM2.5, winter 2023-24"); ax[2].legend(fontsize=8)
ax[2].tick_params(axis="x", rotation=45)
save_fig(fig, "07_prediction"); plt.show()

# %%
to_mongo("model_metrics", res.round(4).assign(train_end=TRAIN_END, n_train=n_tr, n_test=n_te, best_model=best))
to_mongo("model_metrics_by_city", per_city.round(3).assign(model=best), indexes=["city"])
to_mongo("feature_importance", imp.sort_values(ascending=False).reset_index().rename(columns={"index": "feature", 0: "importance"}).round(5))
pred_docs = (bp.select("station_id", "city", F.col("target_date").cast("timestamp").alias("date"),
                       F.round("label", 2).alias("actual_pm25"), F.round("prediction", 2).alias("predicted_pm25"),
                       F.round("pm25_lag0", 2).alias("baseline_pm25")).toPandas())
to_mongo("predictions", pred_docs, indexes=["station_id", "city", "date"])
