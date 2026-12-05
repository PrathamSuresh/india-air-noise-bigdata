"""Small, hand-checkable test of the cleaning rules (run: python -m tests.test_cleaning inside the container)."""
import datetime as dt

from pyspark.sql import functions as F

from src.cleaning import add_short_gap_rows, interpolate_short_gaps, null_impossible, null_stuck_runs
from src.spark_session import get_spark

spark = get_spark("test_cleaning")
t0 = dt.datetime(2020, 1, 1, 0)
# hours 0..9: 10,20,30,30,30,30,30,30,40,-5 | gap of 2 h (10,11 missing) | 12: 60 | gap of 5 h | 18: 90
vals = {0: 10, 1: 20, 2: 30, 3: 30, 4: 30, 5: 30, 6: 30, 7: 30, 8: 40, 9: -5, 12: 60, 18: 90}
rows = [("S1", t0 + dt.timedelta(hours=h), float(v), 1500.0 if h == 0 else 50.0 + h) for h, v in vals.items()]
df = spark.createDataFrame(rows, "station_id string, ts timestamp, pm25 double, pm10 double")
df = df.withColumnRenamed("pm25", "no2").withColumnRenamed("pm10", "pm25")  # no2 carries the pattern, pm25 tests the cap

out = null_impossible(df, diwali_dates=["2019-10-27"], pm25_max=1000)
out = null_stuck_runs(out, ["no2", "pm25"], 6)
out = add_short_gap_rows(out, 3)
out = interpolate_short_gaps(out, ["no2", "pm25"], 3)
res = {r.ts.hour: r for r in out.orderBy("ts").collect()}
for h, r in sorted(res.items()):
    print(h, r.no2, r.pm25, r.is_filled_row, r.gap_hours_before, r.n_interpolated)

assert res[0].pm25 is None, "PM2.5 1500 outside Diwali night is removed (first row: nothing to interpolate from)"
assert all(res[h].no2 is None or res[h].no2 != 30 for h in range(2, 8)), "six identical 30s are a stuck run"
assert res[9].no2 is None or res[9].no2 >= 0, "negative value removed"
assert 10 in res and 11 in res and res[10].is_filled_row, "2-hour gap gets rows"
assert 13 not in res, "5-hour gap is NOT filled"
assert res[18].gap_hours_before == 5, "long gap is marked"
assert abs(res[10].pm25 - 60.0) < 1e-9, "linear interpolation between 59 (h9) and 62 (h12)"
assert abs(res[9].no2 - 45.0) < 1e-9 and abs(res[11].no2 - 55.0) < 1e-9
print("all cleaning tests passed")
