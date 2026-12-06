"""One-off patch: remove OpenAQ monitors that are the same instrument as a CPCB station.

Why: OpenAQ republishes some CPCB-network monitors (IITM, DPCC, TNPCB ...) under other providers and spellings,
so name matching in 02 missed them. Each sits 0-0.1 km from a CPCB station, correlates r ≈ 0.96 with it, and adds
< 0.1 % extra hours. As separate station_ids they double-counted a site in city averages, and two landed in the
wrong city (Hosur's SIPCOT → "Bengaluru", Nerul → "Mumbai"). 02_clean now drops them (< 0.5 km rule); this script
applies the same rule to tables that were already built, because 02/03 cannot be re-run from scratch until the raw
CPCB files are re-downloaded (see PROGRESS.md).

Rewrites: processed/stations, staging/clean/openaq, processed/observations_enriched (years 2021+ only).
Run inside the spark container:  python -m src.fix_openaq_twins
"""
import shutil

from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import path

MAX_KM = 0.5
MARKER = path("processed") / "_OPENAQ_TWINS_FIXED"


def main():
    if MARKER.exists():
        print("already applied:", MARKER.read_text())
        return
    spark = get_spark("fix_openaq_twins")
    st_path = path("processed") / "stations"
    st = spark.read.parquet(str(st_path)).toPandas()
    import numpy as np
    oaq = st[st.station_id.str.startswith("oaq_")]
    cp = st[~st.station_id.str.startswith("oaq_") & st.lat.notna()]
    twins = {}
    for _, r in oaq.iterrows():
        km = np.hypot((cp.lat - r.lat) * 111, (cp.lon - r.lon) * 111 * np.cos(np.radians(r.lat)))
        if km.min() < MAX_KM:
            twins[r.station_id] = cp.loc[km.idxmin(), "station_id"]
    print(f"twins (< {MAX_KM} km): {twins}")
    ids = list(twins)

    # 1. stations dimension (small: pandas round trip)
    tmp = st_path.with_name("stations__tmp")
    spark.createDataFrame(st[~st.station_id.isin(ids)]).coalesce(1).write.mode("overwrite").parquet(str(tmp))
    shutil.rmtree(st_path); tmp.rename(st_path)

    # 2. clean/openaq (2 MB)
    co_path = path("staging") / "clean" / "openaq"
    co = spark.read.parquet(str(co_path))
    n0 = co.count()
    tmp = co_path.with_name("openaq__tmp")
    co.filter(~F.col("station_id").isin(ids)).write.mode("overwrite").partitionBy("year").parquet(str(tmp))
    n1 = spark.read.parquet(str(tmp)).count()
    shutil.rmtree(co_path); tmp.rename(co_path)
    print(f"clean/openaq: {n0:,} -> {n1:,} rows")

    # 3. enriched table, one year partition at a time (OpenAQ only exists 2021+)
    en_path = path("processed") / "observations_enriched"
    total_dropped = 0
    for year in range(2021, 2026):
        ydir = en_path / f"year={year}"
        if not ydir.exists():
            continue
        y = spark.read.parquet(str(ydir))
        n0 = y.count()
        tmp = en_path.with_name(f"enriched__tmp_{year}")
        y.filter(~F.col("station_id").isin(ids)).write.mode("overwrite").partitionBy("month").parquet(str(tmp))
        n1 = spark.read.parquet(str(tmp)).count()
        shutil.rmtree(ydir); tmp.rename(ydir)
        total_dropped += n0 - n1
        print(f"enriched {year}: {n0:,} -> {n1:,} rows")
        spark.sparkContext._jvm.System.gc()
    total = spark.read.parquet(str(en_path)).count()
    msg = f"dropped {len(ids)} twin stations {twins}; enriched rows removed {total_dropped:,}; enriched now {total:,}"
    MARKER.write_text(msg)
    print(msg)


if __name__ == "__main__":
    main()
