"""2025 Wrona-2, Task 2: bike station status.

Run:  spark-submit nextbike_spark.py /user/vagrant/nextbike_src 2>&1 | tee spark_log.txt
Input: nextbike.csv (';', header station_id;num_vehicles_available;num_docks_available;
       num_vehicle_types_available;is_installed;is_renting;is_returning;last_reported)
Works also on NiFi output (id;...;last_reported_date) - columns are normalised below.
"""

import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/nextbike_src"
OUT = f"{BASE}_clean_parquet"


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


spark = SparkSession.builder.appName("nextbike").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

section("1 LOAD")
df = spark.read.option("header", True).option("sep", ";").csv(f"{BASE}/*.csv")
ren = {"id": "station_id", "last_reported_date": "last_reported"}
for old, new in ren.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)
df.printSchema()
print("rows:", df.count())

section("2 DROP INACTIVE (is_renting = FALSE)")
for c in ["num_vehicles_available", "num_docks_available", "num_vehicle_types_available"]:
    df = df.withColumn(c, F.col(c).cast("int"))
if "is_renting" in df.columns:
    df = df.withColumn("is_renting", F.lower("is_renting") == "true")
    print("by is_renting:")
    df.groupBy("is_renting").count().show()
    df = df.filter("is_renting")
print("active rows:", df.count())

section("3 TIMESTAMP + SORT")
# 2025-12-07T17:39:23.894590+00:00 -> to_timestamp parses ISO-8601 directly
df = df.withColumn("last_reported", F.to_timestamp("last_reported")).orderBy(
    "last_reported"
)
df.select("station_id", "last_reported").show(3, truncate=False)

section("4 PARQUET (1 file)")
df.coalesce(1).write.mode("overwrite").parquet(OUT)
print("written:", OUT)

# use latest snapshot per station for per-station questions
w = Window.partitionBy("station_id").orderBy(F.col("last_reported").desc())
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
print("stations:", latest.count())

section("5 BIKES > FREE DOCKS (view)")
latest.filter(F.col("num_vehicles_available") > F.col("num_docks_available")) \
    .createOrReplaceTempView("stations_more_bikes")
spark.sql(
    "SELECT station_id, num_vehicles_available, num_docks_available, last_reported "
    "FROM stations_more_bikes ORDER BY num_vehicles_available DESC"
).show(10, truncate=False)
print("count:", spark.table("stations_more_bikes").count())

section("6 FREE DOCKS, OCCUPANCY %, is_full")
bikes, docks = F.col("num_vehicles_available"), F.col("num_docks_available")
m = (
    latest.withColumn("free_docks", docks)
    .withColumn("capacity", bikes + docks)
    .withColumn(
        "occupancy_pct",
        F.when(bikes + docks > 0, F.round(bikes / (bikes + docks) * 100, 2)),
    )
    .withColumn("is_full", bikes >= docks)
)
m.select(
    "station_id", "num_vehicles_available", "free_docks", "capacity",
    "occupancy_pct", "is_full",
).show(10, truncate=False)

section("7 OCCUPANCY BUCKETS")
o = F.col("occupancy_pct")
bucket = (
    F.when((o >= 0) & (o <= 25), "<0-25%>")
    .when((o > 25) & (o <= 50), "(25-50%>")
    .when((o > 50) & (o <= 75), "(50-75%>")
    .when((o > 75) & (o <= 90), "(75-90%>")
    .when((o > 90) & (o <= 100), "(90-100%>")
    .otherwise("n/a")
)
(
    m.withColumn("bucket", bucket)
    .groupBy("bucket")
    .agg(F.count("*").alias("stations"))
    .orderBy("bucket")
    .show(truncate=False)
)
spark.stop()
