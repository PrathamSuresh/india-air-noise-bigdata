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
# # 10 · MongoDB queries on the stored results (for the viva)
#
# **What this notebook does.** Shows how the *results* of the pipeline, stored in MongoDB database `india_air`, can be
# queried: filters, projections, sorting, aggregation pipelines, and indexes.
#
# **Why MongoDB holds results and not raw data.** Raw and cleaned data (tens of millions of hourly rows) are scanned in
# bulk by Spark, which is what columnar Parquet files are best at. Results are small, varied documents (a cluster
# description, a Diwali summary per city-year, model metrics) that an app or dashboard looks up by key — that is what a
# document database with indexes is good at. Each tool does the job it is designed for.
#
# **Inputs:** MongoDB collections written by notebooks 05–08. **Outputs:** printed query results.
#
# The same queries can be typed in `mongosh`:
# `docker compose exec mongo mongosh india_air`.

# %%
import pandas as pd

from src.utils import mongo_db

db = mongo_db()
for name in sorted(db.list_collection_names()):
    print(f"{name:<26} {db[name].count_documents({}):>8,} documents")

# %% [markdown]
# ## 1 · Find + projection + sort: the 10 most polluted cities
# mongosh: `db.city_rankings.find({}, {_id:0, city:1, pm25:1, years:1}).sort({pm25:-1}).limit(10)`

# %%
pd.DataFrame(db.city_rankings.find({}, {"_id": 0, "city": 1, "pm25": 1, "years": 1, "rank": 1}).sort("pm25", -1).limit(10))

# %% [markdown]
# ## 2 · Filter with operators: Diwali city-years where PM2.5 more than doubled
# mongosh: `db.diwali_effect.find({peak_jump_pct: {$gt: 100}}).sort({peak_jump_pct: -1})`

# %%
pd.DataFrame(db.diwali_effect.find({"peak_jump_pct": {"$gt": 100}},
                                   {"_id": 0, "city": 1, "year": 1, "pre_pm25": 1, "peak_pm25": 1, "peak_jump_pct": 1,
                                    "recovery_days": 1}).sort("peak_jump_pct", -1).limit(15))

# %% [markdown]
# ## 3 · Aggregation pipeline: average Diwali jump per focus city
# `$match` → `$group` → `$sort`, the MongoDB equivalent of `WHERE … GROUP BY … ORDER BY`.

# %%
pipeline = [
    {"$match": {"is_focus": True}},
    {"$group": {"_id": "$city", "years": {"$sum": 1}, "avg_jump_pct": {"$avg": "$peak_jump_pct"},
                "max_peak_pm25": {"$max": "$peak_pm25"}}},
    {"$sort": {"avg_jump_pct": -1}},
]
pd.DataFrame(db.diwali_effect.aggregate(pipeline))

# %% [markdown]
# ## 4 · Lockdown: which pollutant fell most in Lockdown 1? (`$group` with `$avg` and `$median`)
# The mean is pulled by a few cities with odd values (e.g. Chennai PM10 +360 %, probably an instrument change); the median
# (MongoDB 7 `$median` accumulator) is robust to them and matches notebook 05. Same reason we report medians there.

# %%
pipeline = [
    {"$match": {"phase": "Lockdown 1"}},
    {"$group": {"_id": "$pollutant", "cities": {"$sum": 1}, "avg_change_pct": {"$avg": "$change_pct"},
                "median_change_pct": {"$median": {"input": "$change_pct", "method": "approximate"}}}},
    {"$sort": {"median_change_pct": 1}},
]
pd.DataFrame(db.lockdown_effect.aggregate(pipeline))

# %% [markdown]
# ## 5 · Clusters: how many stations of each type per focus city

# %%
pipeline = [
    {"$match": {"city": {"$in": ["Delhi", "Mumbai", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Lucknow"]}}},
    {"$group": {"_id": {"city": "$city", "cluster": "$cluster_name"}, "stations": {"$sum": 1}}},
    {"$sort": {"_id.city": 1, "stations": -1}},
]
pd.DataFrame([{**d["_id"], "stations": d["stations"]} for d in db.station_clusters.aggregate(pipeline)])

# %% [markdown]
# ## 6 · Model results: metrics, and the worst forecast misses in the test period

# %%
display(pd.DataFrame(db.model_metrics.find({}, {"_id": 0, "model": 1, "MAE": 1, "RMSE": 1, "R2": 1, "MAE_vs_baseline_pct": 1})))
pipeline = [
    {"$project": {"_id": 0, "station_id": 1, "city": 1, "date": 1, "actual_pm25": 1, "predicted_pm25": 1,
                  "abs_error": {"$abs": {"$subtract": ["$actual_pm25", "$predicted_pm25"]}}}},
    {"$sort": {"abs_error": -1}}, {"$limit": 8},
]
pd.DataFrame(db.predictions.aggregate(pipeline))

# %% [markdown]
# ## 7 · Indexes: why `find({city: "Bengaluru"})` is fast
# `explain()` shows `IXSCAN` (index scan) instead of `COLLSCAN` (reading every document).

# %%
plan = db.predictions.find({"city": "Bengaluru"}).explain()
stage = plan["queryPlanner"]["winningPlan"]
print("winning plan:", stage.get("stage"), "->", stage.get("inputStage", {}).get("stage"),
      "| index:", stage.get("inputStage", {}).get("indexName"))
print("indexes on predictions:", list(db.predictions.index_information()))

# %% [markdown]
# ## 8 · Bengaluru: best and worst hour at each station (aggregation with `$sort` + `$first`/`$last`)

# %%
pipeline = [
    {"$match": {"pm25": {"$ne": None}}},
    {"$sort": {"station_name": 1, "pm25": 1}},
    {"$group": {"_id": "$station_name", "best_hour": {"$first": "$hour"}, "best_pm25": {"$first": "$pm25"},
                "worst_hour": {"$last": "$hour"}, "worst_pm25": {"$last": "$pm25"}}},
    {"$sort": {"worst_pm25": -1}},
]
pd.DataFrame(db.bengaluru_hourly.aggregate(pipeline))

# %% [markdown]
# ## 9 · Benchmarks stored for the report

# %%
pd.DataFrame(db.benchmarks.find({}, {"_id": 0}))
