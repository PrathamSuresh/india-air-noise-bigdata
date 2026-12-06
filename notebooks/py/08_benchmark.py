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
cols = None if sys.argv[2] == "all" else ["city", "hour", "pm25"]   # "all" = load the whole table, as an analyst often does
df = pd.read_parquet(sys.argv[1], columns=cols)
res = df.groupby(["city", "hour"])["pm25"].mean()
print(len(df), len(res), time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024)
"""


def run_pandas(folder, columns="3"):
    """Run pandas in a child process; poll its memory and kill it above MEM_LIMIT."""
    p = subprocess.Popen([sys.executable, "-c", PANDAS_CODE, str(folder), columns], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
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
# Extra scenario: load the WHOLE enriched table (all 53 columns) and run the same group-by. pandas must materialise
# every column in RAM; Spark's Parquet reader still reads only city/hour/pm25 (column pruning), so its job is unchanged.
s = run_spark(FOLDER["full"])
pdres = run_pandas(FOLDER["full"], columns="all")
rows.append({"size": "full, all columns", "rows": N_FULL, "engine": "PySpark", **{k: s[k] for k in ("status", "seconds", "peak_bytes")}})
rows.append({"size": "full, all columns", "rows": N_FULL, "engine": "pandas", **pdres})
print(f"full, all columns: spark {s['seconds']:6.2f}s {human_size(s['peak_bytes']):>9} | "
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


# spark.read.parquet() lists every year=/month= folder to discover partitions. Over the Windows bind mount that
# listing alone is slow, so it is timed separately and the DataFrames are created once (the listing is cached).
t0 = time.time()
pq_df = spark.read.parquet(str(path("processed") / "observations_enriched"))
t_list = time.time() - t0
csv_df = spark.read.csv(str(csv_dir), header=True, schema=csv_schema)
q_parquet = lambda: pq_df.filter("year = 2023 AND month = 11").groupBy("city").agg(F.avg("pm25")).collect()
q_csv = lambda: csv_df.filter("year = 2023 AND month = 11").groupBy("city").agg(F.avg("pm25")).collect()
q_parquet_full = lambda: pq_df.groupBy("city").agg(F.avg("pm25")).collect()
t_pq, t_csv, t_full = timed(q_parquet), timed(q_csv, reps=2), timed(q_parquet_full, reps=2)
print(f"partition discovery (listing {len(list((path('processed') / 'observations_enriched').glob('year=*/month=*')))} folders): {t_list:.2f}s")
spark.read.parquet(str(path("processed") / "observations_enriched")).filter("year = 2023 AND month = 11") \
    .groupBy("city").agg(F.avg("pm25")).explain()
part_files = len(list((path("processed") / "observations_enriched" / "year=2023" / "month=11").glob("*.parquet")))
all_files = len(list((path("processed") / "observations_enriched").rglob("*.parquet")))
print(f"Parquet, partition pruned (1 month): {t_pq:.2f}s, files read {part_files} of {all_files}")
print(f"Parquet, all months:                 {t_full:.2f}s")
print(f"CSV, full scan + filter:             {t_csv:.2f}s")
prune = pd.DataFrame([{"query": "Nov 2023: Parquet, pruned", "seconds": t_pq},
                      {"query": "all months: Parquet", "seconds": t_full},
                      {"query": "Nov 2023: CSV full scan", "seconds": t_csv}])

# %%
fig, ax = plt.subplots(1, 4, figsize=(22, 4.3))
scale = bench[bench["size"] != "full, all columns"]
for eng, c in [("PySpark", "#C44E52"), ("pandas", "#4C72B0")]:
    b = scale[(scale.engine == eng) & (scale.status == "ok")]
    ax[0].plot(b.rows, b.seconds, marker="o", c=c, label=eng)
    ax[1].plot(b.rows, b.peak_gb, marker="o", c=c, label=eng)
    oom = scale[(scale.engine == eng) & (scale.status != "ok")]
    for r in oom.itertuples():
        ax[0].scatter([r.rows], [r.seconds], marker="x", s=120, c=c); ax[0].annotate("OOM", (r.rows, r.seconds))
for a in ax[:2]:
    a.set_xscale("log"); a.set_xlabel("rows"); a.legend()
ax[0].set_ylabel("seconds"); ax[0].set_title("city × hour mean PM2.5: wall time")
ax[1].set_ylabel("peak memory (GB)"); ax[1].set_title("peak memory"); ax[1].axhline(MEM_LIMIT / 1024 ** 3, ls="--", c="gray")
ax[2].barh(prune["query"], prune.seconds, color=["#55A868", "#8172B2", "#DD8452"])
ax[2].set_xlabel("seconds (query only; partition discovery timed separately)"); ax[2].set_title("Partition pruning")
wide = bench[bench["size"] == "full, all columns"].set_index("engine")
bars = ax[3].bar(wide.index, wide.peak_gb, color=["#C44E52" if e == "PySpark" else "#4C72B0" for e in wide.index])
for bar, (eng, r) in zip(bars, wide.iterrows()):
    label = f"{r.seconds:.0f}s, " + ("OK" if r.status == "ok" else "OOM-killed")
    ax[3].annotate(label, (bar.get_x() + bar.get_width() / 2, r.peak_gb),
                   ha="center", va="bottom")
ax[3].axhline(MEM_LIMIT / 1024 ** 3, ls="--", c="gray"); ax[3].set_ylabel("peak memory (GB)")
ax[3].set_title(f"Whole table ({N_FULL / 1e6:.1f} M rows × all columns)")
fig.tight_layout(); save_fig(fig, "08_benchmark"); plt.show()

# %% [markdown]
# ### How to read the results (honest version for the viva)
# * **When the data fits in RAM, pandas is faster on one laptop.** Spark pays a fixed cost per job (planning, starting
#   tasks, a shuffle for `groupBy`, Python ↔ JVM hand-off) that pandas does not. Three columns of the full table fit
#   in about 1.5 GB, so pandas never struggles in the narrow test.
# * **Spark's memory stays flat; pandas' grows with the data.** pandas must hold every row of every loaded column in RAM.
#   Loading the whole table (all columns), as one often does in exploration, is where pandas hits the memory limit,
#   while Spark runs the same job unchanged because its Parquet reader only reads the columns the query needs
#   (**column pruning**) and streams the rows through partial aggregates.
# * **The real reason for Spark is scale-out:** the same code runs on a cluster when data outgrows one machine; pandas
#   cannot. On a single laptop over a Windows bind mount, file I/O dominates every Spark timing here.
# * **Partition pruning:** filtering on `year`/`month` makes Spark open only that month's folder (see
#   `PartitionFilters` in the plan). Discovering the partitions (listing ~130 folders) is a one-off cost per
#   `spark.read`; it is timed separately so it does not hide the scan difference.

# %%
to_mongo("benchmarks", pd.concat([bench.assign(kind="scaling"),
                                  prune.assign(kind="partition_pruning", engine="PySpark")]).round(4))
(path("processed") / "benchmark_results.json").write_text(json.dumps(
    {"scaling": bench.round(3).to_dict("records"), "pruning": prune.round(3).to_dict("records"),
     "partition_discovery_seconds": round(t_list, 3),
     "files_read_pruned": part_files, "files_total": all_files}, indent=2, default=str))

# %%
shutil.rmtree(BENCH, ignore_errors=True)   # free the disk again
print("benchmark scratch files deleted")
