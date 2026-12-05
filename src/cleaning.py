"""Cleaning rules used by notebook 02. Every function returns the cleaned DataFrame plus counts
of what it changed, so the notebook can log rows/values removed per rule per source.

All rules work on an *hourly, wide* table: one row per (station_id, ts) with one column per pollutant.
"""
from __future__ import annotations

import re

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

POLLUTANTS = ["pm25", "pm10", "no", "no2", "nox", "nh3", "so2", "co", "o3", "benzene", "toluene", "xylene"]


def norm_name(col):
    """'Secretariat, Amaravati - APPCB' -> 'secretariatamaravatiappcb' (used to match stations across sources)."""
    return F.regexp_replace(F.lower(col), r"[^a-z0-9]", "")


def norm_name_py(s: str | None) -> str:
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def standardise_city(col, aliases: dict):
    """Trim, and map old/alternate spellings (Bangalore -> Bengaluru) using config.yaml city_aliases."""
    c = F.trim(col)
    expr = c
    for old, new in aliases.items():
        expr = F.when(F.lower(c) == old.lower(), F.lit(new)).otherwise(expr)
    return expr


def count_nonnull(df: DataFrame, cols) -> dict:
    row = df.agg(*[F.count(c).alias(c) for c in cols]).collect()[0].asDict()
    return {k: int(v) for k, v in row.items()}


# ----------------------------------------------------------------------------- rule 1: duplicates
def drop_duplicates(df: DataFrame, keys=("station_id", "ts")):
    """If a station reports the same hour twice, keep one row (the one with the most non-null values)."""
    filled = sum(F.col(p).isNotNull().cast("int") for p in POLLUTANTS if p in df.columns)
    w = Window.partitionBy(*keys).orderBy(F.desc("_filled"))
    out = (df.withColumn("_filled", filled).withColumn("_rn", F.row_number().over(w))
             .filter("_rn = 1").drop("_rn", "_filled"))
    return out


# ----------------------------------------------------------------------------- rule 2: impossible values
def null_impossible(df: DataFrame, diwali_dates: list[str], pm25_max: float = 1000):
    """Negative concentration -> NULL (a concentration cannot be below zero).
    PM2.5 > pm25_max -> NULL, EXCEPT on Diwali night (18:00 on Diwali to 06:00 next morning, IST),
    when firecrackers really do push PM2.5 above 1000 for a few hours."""
    d = F.to_date("ts")
    hr = F.hour("ts")
    dates = [F.lit(x).cast("date") for x in diwali_dates]
    is_diwali_night = ((d.isin(*dates) & (hr >= 18)) | (F.date_sub(d, 1).isin(*dates) & (hr < 6)))
    out = df
    for p in [c for c in POLLUTANTS if c in df.columns]:
        bad = F.col(p) < 0
        if p == "pm25":
            bad = bad | ((F.col(p) > pm25_max) & ~is_diwali_night)
        out = out.withColumn(p, F.when(bad, None).otherwise(F.col(p)))
    return out


# ----------------------------------------------------------------------------- rule 3: stuck sensors
def null_stuck_runs(df: DataFrame, cols, run_hours: int = 6):
    """A run of >= run_hours consecutive hours with exactly the same value is a stuck sensor -> NULL.

    Trick to do this with one sort: for each row, look back over the last `run_hours` rows. If those rows
    cover exactly run_hours consecutive hours (first ts = ts - (n-1) h) and min == max, the row ENDS a stuck
    window. A row is stuck if any window that ends within the next run_hours-1 rows ends a stuck window.
    All windows use the same partition + ordering, so Spark sorts the data once for all pollutants."""
    n = run_hours
    w = Window.partitionBy("station_id").orderBy("ts")
    back = w.rowsBetween(-(n - 1), 0)
    fwd = w.rowsBetween(0, n - 1)
    span_ok = (F.col("ts").cast("long") - F.first("ts").over(back).cast("long")) == (n - 1) * 3600
    # phase 1: one select with all "does this row end a stuck window?" flags (single Window operator)
    ends = [(span_ok & (F.count(c).over(back) == n) & (F.max(c).over(back) == F.min(c).over(back)))
            .cast("int").alias(f"_end_{c}") for c in cols]
    tmp = df.select("*", *ends)
    # phase 2: a value is stuck if a stuck window ends at this row or within the next n-1 rows
    others = [c for c in tmp.columns if c not in cols and not c.startswith("_end_")]
    fixed = [F.when(F.max(f"_end_{c}").over(fwd) == 1, None).otherwise(F.col(c)).alias(c) for c in cols]
    return tmp.select(*others, *fixed).select(*df.columns)


# ----------------------------------------------------------------------------- rule 4: gaps
def add_short_gap_rows(df: DataFrame, max_gap_hours: int = 3):
    """Insert empty rows for missing hours, but only inside short gaps (<= max_gap_hours missing hours),
    so they can be interpolated. Longer gaps stay missing (no rows), and are marked on the next real row
    in `gap_hours_before`."""
    w = Window.partitionBy("station_id").orderBy("ts")
    nxt = F.lead("ts").over(w)
    gap = (nxt.cast("long") - F.col("ts").cast("long")) / 3600 - 1     # missing hours after this row
    base = df.withColumn("_missing_after", gap).withColumn("is_filled_row", F.lit(False))
    new_rows = (base.filter((F.col("_missing_after") >= 1) & (F.col("_missing_after") <= max_gap_hours))
                .select("station_id", F.explode(F.expr(
                    "sequence(ts + INTERVAL 1 HOUR, ts + make_dt_interval(0, CAST(_missing_after AS INT)), INTERVAL 1 HOUR)"
                )).alias("ts")))
    for c in df.columns:
        if c not in ("station_id", "ts"):
            new_rows = new_rows.withColumn(c, F.lit(None).cast(df.schema[c].dataType))
    new_rows = new_rows.withColumn("is_filled_row", F.lit(True))
    out = base.drop("_missing_after").unionByName(new_rows)
    prev = F.lag("ts").over(w)
    return out.withColumn("gap_hours_before",
                          F.coalesce(((F.col("ts").cast("long") - prev.cast("long")) / 3600 - 1).cast("int"), F.lit(0)))


def interpolate_short_gaps(df: DataFrame, cols, max_gap_hours: int = 3):
    """Linear interpolation of a NULL value when the previous and next real values of the same station are
    at most max_gap_hours+1 hours apart (i.e. at most max_gap_hours missing in between). Adds `n_interpolated`."""
    # Previous value: last non-null over (start .. previous row). Next value: the same thing over the REVERSED
    # order. Why not first() over (next row .. end)? Spark recomputes an "unbounded following" frame for every
    # row (O(n^2) per station - it ran for hours); an "unbounded preceding" frame just grows, O(n).
    before = Window.partitionBy("station_id").orderBy("ts").rowsBetween(Window.unboundedPreceding, -1)
    after = Window.partitionBy("station_id").orderBy(F.col("ts").desc()).rowsBetween(Window.unboundedPreceding, -1)
    t = F.col("ts").cast("long")
    # phase 1: previous/next non-null value and its time, for every pollutant, in one select
    ctx = []
    for c in cols:
        ctx += [F.last(c, ignorenulls=True).over(before).alias(f"_pv_{c}"),
                F.last(F.when(F.col(c).isNotNull(), t), ignorenulls=True).over(before).alias(f"_pt_{c}"),
                F.last(c, ignorenulls=True).over(after).alias(f"_nv_{c}"),
                F.last(F.when(F.col(c).isNotNull(), t), ignorenulls=True).over(after).alias(f"_nt_{c}")]
    tmp = df.select("*", *ctx)
    # phase 2: plain column arithmetic, no windows
    outs, flags = [], []
    for c in cols:
        pv, pt, nv, nt = (F.col(f"_{k}_{c}") for k in ("pv", "pt", "nv", "nt"))
        can = F.col(c).isNull() & pt.isNotNull() & nt.isNotNull() & ((nt - pt) <= (max_gap_hours + 1) * 3600)
        outs.append(F.when(can, pv + (nv - pv) * (t - pt) / (nt - pt)).otherwise(F.col(c)).alias(c))
        flags.append(can.cast("int"))
    keep = [c for c in df.columns if c not in cols]
    extra = [sum(flags).alias("n_interpolated")]
    if "pm25" in cols:
        extra.append(flags[cols.index("pm25")].cast("boolean").alias("pm25_interpolated"))
    return tmp.select(*keep, *outs, *extra)
