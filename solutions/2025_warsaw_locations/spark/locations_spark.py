"""2025 Wrona-1, Task 2: Warsaw vehicle positions.

Run:  spark-submit locations_spark.py /user/vagrant/locations 2>&1 | tee spark_log.txt
Input: CSVs from NiFi (trams_*.csv, standard_*.csv, express_*.csv, unmatched_*.csv)
       header: id,line,brigade,lat,lon,time
"""

import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/locations"
OUT = f"{BASE}_clean_parquet"
# Sheet swaps lat/lon; real Warsaw: lat ~52.2, lon ~21.0
LAT_MIN, LAT_MAX = 51.50, 52.50
LON_MIN, LON_MAX = 20.50, 21.50


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


spark = SparkSession.builder.appName("warsaw_locations").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # bad date -> null

# 1. read all CSVs + union --------------------------------------------------
section("1 LOAD + UNION")
parts = []
for kind in ["trams", "standard", "express", "unmatched"]:
    try:
        d = (
            spark.read.option("header", True)
            .csv(f"{BASE}/{kind}_*.csv")
            .withColumn("kind", F.lit(kind))
        )
        print(kind, d.count())
        parts.append(d)
    except Exception as e:  # pattern matched no files
        print(kind, "-> no files", type(e).__name__)
df = parts[0]
for p in parts[1:]:
    df = df.unionByName(p)
df = df.withColumn("file_origin", F.input_file_name())
df.printSchema()
print("all rows:", df.count())

# 2. drop missing coordinates ------------------------------------------------
section("2 CLEAN NULL COORDS")
df = df.withColumn("lat", F.expr("try_cast(lat AS double)")).withColumn(
    "lon", F.expr("try_cast(lon AS double)")
)
df = df.dropna(subset=["lat", "lon"])
print("with coords:", df.count())

# 3. Warsaw bbox --------------------------------------------------------------
section("3 WARSAW BBOX")
df = df.filter(
    F.col("lat").between(LAT_MIN, LAT_MAX)
    & (F.col("lon") > LON_MIN)
    & (F.col("lon") < LON_MAX)
)
print("in Warsaw:", df.count())

# 4. time -> timestamp, sort -------------------------------------------------
section("4 TIMESTAMP + SORT")
df = (
    df.withColumn("time", F.to_timestamp("time", "yyyy-MM-dd HH:mm:ss"))
    .dropna(subset=["time"])
    .orderBy("time")
)
df.show(5, truncate=False)

# 5. parquet, 1 file ---------------------------------------------------------
section("5 PARQUET (1 file)")
df.coalesce(1).write.mode("overwrite").parquet(OUT)
print("written:", OUT)

# 6. latest position per vehicle -> view -------------------------------------
section("6 LATEST POSITION PER VEHICLE (view)")
w = Window.partitionBy("id").orderBy(F.col("time").desc())
latest = (
    df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
)
latest.createOrReplaceTempView("latest_positions")
spark.sql(
    "SELECT id, line, lat, lon, time FROM latest_positions ORDER BY time DESC"
).show(10, truncate=False)
print("vehicles:", latest.count())

# 7. active vehicles per line in last 15 min (relative to newest record) ----
section("7 ACTIVE PER LINE, LAST 15 MIN")
max_t = df.agg(F.max("time")).first()[0]
print("newest record:", max_t)
(
    df.filter(F.col("time") >= F.lit(max_t) - F.expr("INTERVAL 15 MINUTES"))
    .groupBy("line")
    .agg(F.countDistinct("id").alias("active_vehicles"))
    .orderBy(F.desc("active_vehicles"))
    .show(20, truncate=False)
)

# 8. active vehicles in 15-min tumbling windows ------------------------------
section("8 ACTIVE IN 15-MIN WINDOWS")
(
    df.groupBy(F.window("time", "15 minutes"))
    .agg(F.countDistinct("id").alias("active_vehicles"))
    .select("window.start", "window.end", "active_vehicles")
    .orderBy("start")
    .show(50, truncate=False)
)

spark.stop()
