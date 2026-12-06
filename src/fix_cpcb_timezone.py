"""One-off correction of data/staging/cpcb_hourly (run once, on 2026-12-06).

The CPCB 15-min archive stores Indian wall-clock time but labels it UTC. The first ingest trusted the label, so every
hourly bucket H (IST) actually holds readings from wall-clock [H-5:30, H-4:30). The raw files had been deleted for disk
space, so instead of re-ingesting we shift the hourly table by -5 h: bucket H becomes H-5 and covers [H-5:30, H-4:30),
i.e. the value at hour L is centred on L (+-30 min). Notebook 01 now converts correctly for future runs.

Run:  python -m src.fix_cpcb_timezone
"""
import shutil

from pyspark.sql import functions as F

from src.spark_session import get_spark
from src.utils import path

MARKER = "_TZ_FIXED"


def main():
    spark = get_spark("fix_cpcb_timezone")
    src = path("staging", "cpcb_hourly")
    if (src / MARKER).exists():
        print("already corrected"); return
    tmp = path("staging", "cpcb_hourly_tzfix")
    shutil.rmtree(tmp, ignore_errors=True)
    df = spark.read.parquet(str(src))
    n_in = df.count()
    fixed = (df.withColumn("ts", F.col("ts") - F.expr("INTERVAL 5 HOURS"))
               .withColumn("year", F.year("ts")).withColumn("month", F.month("ts")))
    fixed.repartition("year", "month").write.partitionBy("year", "month").parquet(str(tmp))
    n_out = spark.read.parquet(str(tmp)).count()
    assert n_in == n_out, (n_in, n_out)
    shutil.rmtree(src)
    tmp.rename(src)
    (src / MARKER).write_text("ts shifted by -5 hours (IST wall-clock mislabelled as UTC)\n")
    print(f"corrected {n_out:,} rows")


if __name__ == "__main__":
    main()
