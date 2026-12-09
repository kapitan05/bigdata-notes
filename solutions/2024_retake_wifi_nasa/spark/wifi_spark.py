"""Jan 2024 retake, Task 2b: NYC WiFi hotspots.

Run: spark-submit wifi_spark.py /user/vagrant/csv_data 2>&1 | tee spark_log.txt
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/csv_data"
SRC = f"{BASE}/WIFI.csv"
OUT_GRID = "/user/vagrant/spark_out/wifi_grid"
CUTOFF = "2017-12-31"


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


spark = SparkSession.builder.appName("wifi").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

section("1 LOAD")
df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .option("quote", '"')
    .option("escape", '"')
    .csv(SRC)
)

section("2 SCHEMA, COUNT, SUM(COUNDIST)")
df.printSchema()
print("rows:", df.count())
df.select(F.sum(F.col("COUNDIST").cast("long")).alias("sum_coundist")).show()

section("3 GRID (rounded LAT x LON) -> HDFS")
grid = (
    df.withColumn("lat_r", F.round(F.col("LAT").cast("double")))
    .withColumn("lon_r", F.round(F.col("LON").cast("double")))
    .dropna(subset=["lat_r", "lon_r"])
    .groupBy("lat_r", "lon_r")
    .count()
    .orderBy(F.desc("count"))
)
grid.show(20)
grid.coalesce(1).write.mode("overwrite").option("header", True).csv(OUT_GRID)
print("written:", OUT_GRID)

section(f"4 MIN/MAX BIN PER PROVIDER, ACTIVATED < {CUTOFF} -> temp view")
# ACTIVATED = '11/21/2017 12:00:00 AM +0000' -> take date part
act = F.to_date(F.substring("ACTIVATED", 1, 10), "MM/dd/yyyy")
res = (
    df.withColumn("activated_date", act)
    .filter(F.col("activated_date") < F.lit(CUTOFF).cast("date"))
    .groupBy("PROVIDER")
    .agg(
        F.min(F.col("BIN").cast("long")).alias("min_bin"),
        F.max(F.col("BIN").cast("long")).alias("max_bin"),
        F.count("*").alias("n"),
    )
)
res.createOrReplaceTempView("provider_bin")
spark.sql("SELECT * FROM provider_bin ORDER BY n DESC").show(50, truncate=False)
spark.stop()
