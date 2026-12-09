"""Dec 2020, Task 2: UK road accidents 2018.

Run: spark-submit accidents_spark.py /user/vagrant/prog 2>&1 | tee spark_log.txt
Needs <base>/Accidents.csv and <base>/Casualties.csv (adjust names below).
"""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/prog"
ACC, CAS = f"{BASE}/Accidents*.csv", f"{BASE}/Casualties*.csv"
OUT = "/user/vagrant/spark_out/max_speed_per_day_type"
DAYS = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday",
        5: "Thursday", 6: "Friday", 7: "Saturday"}


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


def lower_cols(d: DataFrame) -> DataFrame:
    """Accident_Index / accident_index -> accident_index (works for both releases)."""
    return d.toDF(*[c.strip().lstrip("﻿").lower() for c in d.columns])


try:
    spark = SparkSession.builder.appName("accidents").enableHiveSupport().getOrCreate()
except Exception:  # no Hive classes -> in-memory catalog (table still on disk)
    spark = (
        SparkSession.builder.appName("accidents")
        .config("spark.sql.catalogImplementation", "in-memory")
        .getOrCreate()
    )
spark.sparkContext.setLogLevel("WARN")

section("1 LOAD")
rd = spark.read.option("header", True).option("inferSchema", True)
acc = lower_cols(rd.csv(ACC))
cas = lower_cols(rd.csv(CAS))

section("2 SCHEMA + COUNT")
acc.printSchema()
cas.printSchema()
print("accidents:", acc.count(), " casualties:", cas.count())

section("3 AVG NUMBER OF CASUALTIES PER DAY OF WEEK")
day_map = F.create_map(*[x for k, v in DAYS.items() for x in (F.lit(k), F.lit(v))])
(
    acc.groupBy("day_of_week")
    .agg(F.round(F.avg("number_of_casualties"), 3).alias("avg_casualties"))
    .withColumn("day_name", day_map[F.col("day_of_week")])
    .orderBy("day_of_week")
    .show()
)

section("4 POLICE ATTENDED, PER POLICE FORCE -> SQL TABLE")
police = (
    acc.filter(F.col("did_police_officer_attend_scene_of_accident") == 1)
    .groupBy("police_force")
    .agg(F.count("*").alias("accidents_with_police"))
)
spark.sql("DROP TABLE IF EXISTS police_attendance")
police.write.mode("overwrite").saveAsTable("police_attendance")
spark.sql(
    "SELECT * FROM police_attendance ORDER BY accidents_with_police DESC"
).show(50)
spark.sql("SHOW TABLES").show()

section("5 MAX SPEED LIMIT PER DAY x CASUALTY TYPE -> HDFS")
res = (
    acc.select("accident_index", "date", "speed_limit")
    .join(cas.select("accident_index", "casualty_type"), "accident_index")
    .withColumn("date", F.to_date("date", "dd/MM/yyyy"))
    .filter(F.col("speed_limit") > 0)  # -1 = missing
    .groupBy("date", "casualty_type")
    .agg(F.max("speed_limit").alias("max_speed_limit"))
    .orderBy("date", "casualty_type")
)
res.show(20)
res.coalesce(1).write.mode("overwrite").option("header", True).csv(OUT)
print("written:", OUT)
spark.stop()
