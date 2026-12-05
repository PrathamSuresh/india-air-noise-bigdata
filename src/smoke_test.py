"""Stage 0 check: Spark runs in local mode and MongoDB is reachable from the spark container."""
import os

from pymongo import MongoClient

from src.spark_session import get_spark

spark = get_spark("smoke-test")
print("Spark", spark.version, "| master", spark.sparkContext.master,
      "| driver memory", spark.conf.get("spark.driver.memory"),
      "| cores", spark.sparkContext.defaultParallelism)
df = spark.range(1_000_000).selectExpr("id % 7 AS k", "id AS v").groupBy("k").count()
print("groupBy over 1M rows ->", df.count(), "groups")
spark.stop()

client = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000)
print("MongoDB", client.server_info()["version"])
col = client["india_air"]["_smoke_test"]
col.insert_one({"ok": True})
print("Mongo round trip:", col.find_one({"ok": True}, {"_id": 0}))
col.drop()
