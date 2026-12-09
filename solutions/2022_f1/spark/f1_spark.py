"""Dec 2022 sheet 1, Task 2: Formula 1 results.

Run: spark-submit f1_spark.py /user/vagrant/f1 2>&1 | tee spark_log.txt
"""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/f1"
OUT = f"{BASE}_joined_parquet"
YEARS = [2008, 2009]


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


spark = SparkSession.builder.appName("f1").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def load(name: str, enc: str = "UTF-8") -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("nullValue", "\\N")  # F1 data marks missing as \N
        .option("encoding", enc)
        .csv(f"{BASE}/{name}.csv")
    )


section("1 LOAD")
results = load("results")
races = load("races")
drivers = load("drivers", "ISO-8859-1")  # accented names

section("2 SCHEMA + COUNT")
for n, d in [("results", results), ("races", races), ("drivers", drivers)]:
    print(f"--- {n}: {d.count()} rows")
    d.printSchema()

section("3 JOIN")
# rename colliding columns BEFORE the join (name/time/number/url/date)
results = results.withColumnRenamed("number", "car_number").withColumnRenamed(
    "time", "result_time"
)
races = (
    races.withColumnRenamed("name", "race_name")
    .withColumnRenamed("date", "race_date")
    .withColumnRenamed("time", "race_time")
    .withColumnRenamed("url", "race_url")
)
drivers = drivers.withColumnRenamed("number", "driver_number").withColumnRenamed(
    "url", "driver_url"
)
joined = results.join(races, "raceId").join(drivers, "driverId")
joined = joined.withColumn(
    "fastestLapSpeed", F.col("fastestLapSpeed").cast("double")
).withColumn("points", F.col("points").cast("double"))
print("joined rows:", joined.count(), "(results:", results.count(), ")")

section("4 PARQUET (all columns)")
joined.coalesce(1).write.mode("overwrite").parquet(OUT)
print("written:", OUT)

section(f"5 AVG FASTEST LAP SPEED {YEARS}")
joined.filter(F.col("year").isin(YEARS)).agg(
    F.round(F.avg("fastestLapSpeed"), 3).alias("avg_fastest_lap_speed")
).show()
# per year as bonus
joined.filter(F.col("year").isin(YEARS)).groupBy("year").agg(
    F.round(F.avg("fastestLapSpeed"), 3).alias("avg_speed")
).orderBy("year").show()

section("6 GROUP nationality, year, race")
g = joined.groupBy("nationality", "year", "race_name").agg(
    F.sum("points").alias("total_points"),
    F.max("fastestLapSpeed").alias("max_lap_speed"),
)
g.orderBy(F.desc("year"), F.desc("total_points")).show(10, truncate=False)

section("7 VIEW")
g.createOrReplaceTempView("f1_grouped")
print("view f1_grouped created")

section("8 ROWS + MAX POINTS PER NATIONALITY (from view)")
spark.sql("""
    SELECT nationality, COUNT(*) AS rows, MAX(total_points) AS max_points
    FROM f1_grouped GROUP BY nationality ORDER BY max_points DESC
""").show(50, truncate=False)
spark.stop()
