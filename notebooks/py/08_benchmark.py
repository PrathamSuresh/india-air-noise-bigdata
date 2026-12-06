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
# # 08 · Benchmark — why this is a big-data problem
#
# **What this stage does.**
# 1. Runs the **same aggregation** — mean PM2.5 per city × hour of day — on 100 k, 1 M, 10 M rows and the full
#    hourly dataset, with **pandas** and with **PySpark**, recording wall time and peak memory.
#    Pandas runs in a separate process that is stopped if it uses more than **3.5 GB** (the Docker VM has 8 GB and
#    Spark's JVM is running too); hitting the limit is recorded as "out of memory".
# 2. Shows **partition pruning**: "mean PM2.5 per city in November 2023" on the year/month-partitioned Parquet vs a full
#    scan of the same data as one CSV file.
#
# **Inputs:** `processed/observations_enriched`. **Outputs:** throw-away test files in `data/_benchmark` (deleted at the end),
# `reports/figures/08_*.png`, MongoDB `benchmarks`.
#
# **Spark UI.** While this notebook runs, open <http://localhost:4040>: the *Jobs* tab lists one job per action
# (`count`, `collect`, `write`), *Stages* shows the shuffle boundary of the `groupBy` (two stages: partial aggregate,
# then final aggregate after the Exchange), and *SQL / DataFrame* shows the physical plan with
# `PartitionFilters: [year = 2023, month = 11]` for the pruned query. For the report, take screenshots of
# (a) the Jobs tab, (b) the DAG of the city×hour query, (c) the SQL tab of the pruned query showing "number of files read".

# %%
import json
import os
import shutil
import subprocess
import sys
import threading
import time

import matplotlib.pyplot as plt
import pandas as pd
import psutil
from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import dir_size, human_size, path, save_fig, to_mongo

spark = get_spark("08_benchmark")
# Throw-away test files; deleted at the end of the notebook (the laptop has only ~1-2 GB free disk).
BENCH = path("processed").parent / "_benchmark"
BENCH.mkdir(parents=True, exist_ok=True)
obs = spark.read.parquet(str(path("processed") / "observations_enriched"))
cols = obs.select("station_id", "city", "ts", "hour", "pm25", "pm10", "no2", "year", "month").filter("city IS NOT NULL")
N_FULL = cols.count()
print(f"full dataset: {N_FULL:,} rows")
MEM_LIMIT = 3.5 * 1024 ** 3

# %% [markdown]
# ## 1 · Prepare inputs of each size (Parquet, one folder per size)

# %%
SIZES = {"100k": 100_000, "1M": 1_000_000, "10M": 10_000_000, "full": N_FULL}
FOLDER = {}
for label, n in SIZES.items():
    if label == "full":   # the full dataset is the real partitioned table itself (no copy: disk is tight)
        FOLDER[label] = path("processed") / "observations_enriched"
    else:
        FOLDER[label] = BENCH / f"rows_{label}"
        if not FOLDER[label].exists():
            cols.limit(n).select("city", "hour", "pm25").write.mode("overwrite").parquet(str(FOLDER[label]))
    print(label, human_size(dir_size(FOLDER[label])))

# %% [markdown]
# ## 2 · Pandas vs PySpark: mean PM2.5 by city × hour

# %%
PANDAS_CODE = r"""
import sys, time, resource, pandas as pd
t0 = time.time()
df = pd.read_parquet(sys.argv[1], columns=["city", "hour", "pm25"])
res = df.groupby(["city", "hour"])["pm25"].mean()
print(len(df), len(res), time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024)
"""


def run_pandas(folder):
    """Run pandas in a child process; poll its memory and kill it above MEM_LIMIT."""
    p = subprocess.Popen([sys.executable, "-c", PANDAS_CODE, str(folder)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    proc, peak, killed = psutil.Process(p.pid), 0, False
    t0 = time.time()
    while p.poll() is None:
        try:
            rss = proc.memory_info().rss
        except psutil.NoSuchProcess:
            break
        peak = max(peak, rss)
        if rss > MEM_LIMIT:
            p.kill(); killed = True; break
        time.sleep(0.05)
    out, err = p.communicate()
    wall = time.time() - t0
    if killed:
        return {"status": f"out of memory (> {MEM_LIMIT / 1024 ** 3:.1f} GB)", "seconds": wall, "peak_bytes": peak}
    if p.returncode != 0:
        return {"status": "failed: " + err.strip().splitlines()[-1][:120], "seconds": wall, "peak_bytes": peak}
    n, groups, secs, maxrss = out.split()
    return {"status": "ok", "seconds": float(secs), "peak_bytes": max(peak, int(maxrss))}


def spark_jvm():
    me = psutil.Process()
    return [c for c in me.children(recursive=True) if "java" in c.name()]


def run_spark(folder):
    """Time the Spark job and sample the JVM's resident memory while it runs."""
    jvms = spark_jvm()
    peak, stop = [0], threading.Event()

    def sample():
        while not stop.is_set():
            peak[0] = max(peak[0], sum(j.memory_info().rss for j in jvms))
            time.sleep(0.05)
    th = threading.Thread(target=sample); th.start()
    t0 = time.time()
    res = spark.read.parquet(str(folder)).groupBy("city", "hour").agg(F.avg("pm25")).collect()
    secs = time.time() - t0
    stop.set(); th.join()
    return {"status": "ok", "seconds": secs, "peak_bytes": peak[0], "groups": len(res)}


rows = []
for label in SIZES:
    folder = FOLDER[label]
    run_spark(folder)                         # warm-up: JIT + file listing cache, not timed
    s = run_spark(folder)
    pdres = run_pandas(folder)
    rows.append({"size": label, "rows": SIZES[label], "engine": "PySpark", **{k: s[k] for k in ("status", "seconds", "peak_bytes")}})
    rows.append({"size": label, "rows": SIZES[label], "engine": "pandas", **pdres})
    print(f"{label:>5}: spark {s['seconds']:6.2f}s  {human_size(s['peak_bytes']):>9} | "
          f"pandas {pdres['seconds']:6.2f}s {human_size(pdres['peak_bytes']):>9} {pdres['status']}")
bench = pd.DataFrame(rows)
bench["peak_gb"] = bench.peak_bytes / 1024 ** 3
print(bench.round(3).to_string(index=False))

# %% [markdown]
# Note on memory: the Spark number is the RSS of the whole JVM (its heap is reserved up front, so it starts high and
# stays flat), while the pandas number grows with the data because pandas must hold **all rows in RAM at once**.
# Spark streams through the files partition by partition and only keeps the small per-group partial sums.

# %% [markdown]
# ## 3 · Partition pruning: one month from partitioned Parquet vs a full CSV scan

# %%
# The CSV copy is gzip-compressed (8 files): plain CSV would need ~2 GB that the laptop does not have.
# Gzip is also how raw CSV dumps usually arrive; Spark must decompress and parse every line to filter.
csv_dir = BENCH / "observations_csv"
if not csv_dir.exists():
    (cols.select("city", "pm25", "year", "month").coalesce(8)
     .write.mode("overwrite").option("header", True).option("compression", "gzip").csv(str(csv_dir)))
print("CSV copy:", human_size(dir_size(csv_dir)), "| partitioned Parquet:",
      human_size(dir_size(path("processed") / "observations_enriched")))
csv_schema = "city STRING, pm25 DOUBLE, year INT, month INT"


def timed(fn, reps=3):
    best = None
    for _ in range(reps):
        t0 = time.time(); fn(); dt_ = time.time() - t0
        best = dt_ if best is None else min(best, dt_)
    return best


q_parquet = lambda: (spark.read.parquet(str(path("processed") / "observations_enriched"))
                     .filter("year = 2023 AND month = 11").groupBy("city").agg(F.avg("pm25")).collect())
q_csv = lambda: (spark.read.csv(str(csv_dir), header=True, schema=csv_schema)
                 .filter("year = 2023 AND month = 11").groupBy("city").agg(F.avg("pm25")).collect())
q_parquet_full = lambda: (spark.read.parquet(str(path("processed") / "observations_enriched"))
                          .groupBy("city").agg(F.avg("pm25")).collect())
t_pq, t_csv, t_full = timed(q_parquet), timed(q_csv, reps=2), timed(q_parquet_full, reps=2)
spark.read.parquet(str(path("processed") / "observations_enriched")).filter("year = 2023 AND month = 11") \
    .groupBy("city").agg(F.avg("pm25")).explain()
part_files = len(list((path("processed") / "observations_enriched" / "year=2023" / "month=11").glob("*.parquet")))
all_files = len(list((path("processed") / "observations_enriched").rglob("*.parquet")))
print(f"Parquet, partition pruned (1 month): {t_pq:.2f}s, files read {part_files} of {all_files}")
print(f"Parquet, all months:                 {t_full:.2f}s")
print(f"CSV, full scan + filter:             {t_csv:.2f}s")
prune = pd.DataFrame([{"query": "Nov 2023 – partitioned Parquet (pruned)", "seconds": t_pq},
                      {"query": "all data – Parquet", "seconds": t_full},
                      {"query": "Nov 2023 – CSV full scan", "seconds": t_csv}])

# %%
fig, ax = plt.subplots(1, 3, figsize=(17, 4.3))
for eng, c in [("PySpark", "#C44E52"), ("pandas", "#4C72B0")]:
    b = bench[(bench.engine == eng) & (bench.status == "ok")]
    ax[0].plot(b.rows, b.seconds, marker="o", c=c, label=eng)
    ax[1].plot(b.rows, b.peak_gb, marker="o", c=c, label=eng)
    oom = bench[(bench.engine == eng) & (bench.status != "ok")]
    for r in oom.itertuples():
        ax[0].scatter([r.rows], [r.seconds], marker="x", s=120, c=c); ax[0].annotate("OOM", (r.rows, r.seconds))
for a in ax[:2]:
    a.set_xscale("log"); a.set_xlabel("rows"); a.legend()
ax[0].set_ylabel("seconds"); ax[0].set_title("city × hour mean PM2.5: wall time")
ax[1].set_ylabel("peak memory (GB)"); ax[1].set_title("peak memory"); ax[1].axhline(MEM_LIMIT / 1024 ** 3, ls="--", c="gray")
ax[2].barh(prune["query"], prune.seconds, color=["#55A868", "#8172B2", "#DD8452"])
ax[2].set_xlabel("seconds"); ax[2].set_title("Partition pruning")
save_fig(fig, "08_benchmark"); plt.show()

# %%
to_mongo("benchmarks", pd.concat([bench.assign(kind="scaling"),
                                  prune.assign(kind="partition_pruning", engine="PySpark")]).round(4))
(path("processed") / "benchmark_results.json").write_text(json.dumps(
    {"scaling": bench.round(3).to_dict("records"), "pruning": prune.round(3).to_dict("records"),
     "files_read_pruned": part_files, "files_total": all_files}, indent=2, default=str))

# %%
shutil.rmtree(BENCH, ignore_errors=True)   # free the disk again
print("benchmark scratch files deleted")
