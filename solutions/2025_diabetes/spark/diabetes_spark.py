"""2025 LeON, Task 2: UCI Diabetes (merged by NiFi).

Run:  spark-submit diabetes_spark.py /user/vagrant/data/diabetes 2>&1 | tee spark_log.txt
Input: <base>/raw/*  lines: date \t time \t code \t value [\t or ; src_file]
Output: <base>/processed (Parquet)
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/data/diabetes"
RAW, OUT = f"{BASE}/raw/*", f"{BASE}/processed"
BG_CODES = [48, 57, 58, 59, 60, 61, 62, 63, 64]  # blood glucose measurements
PRE, POST = [58, 60, 62, 64], [59, 61, 63]  # before / after meal
HYPO_CODE, HYPO_MGDL = 65, 70


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


spark = SparkSession.builder.appName("diabetes").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # 06-31 -> null

# 1-2. load as text and split on tab or ';' (NiFi filename column) -----------
section("1-2 LOAD + SCHEMA + COUNT")
lines = spark.read.text(RAW).withColumn("file_origin", F.input_file_name())
parts = F.split(F.col("value"), "[\t;]")
df = lines.select(
    parts.getItem(0).alias("date"),
    parts.getItem(1).alias("time"),
    parts.getItem(2).alias("code"),
    parts.getItem(3).alias("value"),
    parts.getItem(4).alias("src_file"),  # null if NiFi column missing
    "file_origin",
).filter(F.length(F.trim("value")) > 0)
df.printSchema()
df.show(5, truncate=False)
n_raw = df.count()
print("records:", n_raw)

# 3. file_origin + number of merged files ------------------------------------
section("3 FILE ORIGIN")
print("merged HDFS files:", df.select("file_origin").distinct().count())
print("original patient files:", df.select("src_file").distinct().count())
df.groupBy("file_origin").count().show(truncate=False)

# 4. cleaning ----------------------------------------------------------------
section("4 CLEAN")
df = (
    df.withColumn("code", F.expr("try_cast(code AS INT)"))
    .withColumn("value", F.expr("try_cast(trim(value) AS INT)"))
    .withColumn(
        "ts", F.to_timestamp(F.concat_ws(" ", "date", "time"), "MM-dd-yyyy H:mm")
    )
    .withColumn("patient", F.coalesce(F.col("src_file"), F.col("file_origin")))
)
print("non-numeric value:", df.filter(F.col("value").isNull()).count())
print("invalid date/time:", df.filter(F.col("ts").isNull()).count())
is_bg = F.col("code").isin(BG_CODES)
clean = df.dropna(subset=["code", "value", "ts"]).filter(
    ~is_bg | F.col("value").between(1, 600)
)
print("clean records:", clean.count(), "removed:", n_raw - clean.count())
clean = clean.withColumn(
    "meal_phase",
    F.when(F.col("code").isin(PRE), "pre")
    .when(F.col("code").isin(POST), "post")
    .when(is_bg, "other_bg"),
)

# 5. descriptive stats pre / post meal ---------------------------------------
section("5 GLUCOSE STATS PRE/POST")
(
    clean.filter(F.col("meal_phase").isin("pre", "post"))
    .groupBy("meal_phase")
    .agg(
        F.count("*").alias("n"),
        F.round(F.mean("value"), 2).alias("mean"),
        F.percentile_approx("value", 0.5).alias("median"),
        F.min("value").alias("min"),
        F.max("value").alias("max"),
        F.round(F.stddev("value"), 2).alias("stddev"),
    )
    .show()
)

# 6. processed parquet --------------------------------------------------------
section("6 WRITE PARQUET")
clean.write.mode("overwrite").parquet(OUT)
print("written:", OUT)

# 7. view + queries ------------------------------------------------------------
section("7 VIEW diabetes_view")
clean.createOrReplaceTempView("diabetes_view")
print("avg change post - pre per patient (same day):")
spark.sql(f"""
    WITH d AS (
      SELECT patient, to_date(ts) AS day,
             AVG(CASE WHEN code IN ({",".join(map(str, PRE))}) THEN value END) AS pre,
             AVG(CASE WHEN code IN ({",".join(map(str, POST))}) THEN value END) AS post
      FROM diabetes_view GROUP BY patient, to_date(ts))
    SELECT patient, ROUND(AVG(post - pre), 2) AS avg_glucose_change, COUNT(*) AS days
    FROM d WHERE pre IS NOT NULL AND post IS NOT NULL
    GROUP BY patient ORDER BY patient
""").show(80, truncate=False)

print("hypoglycemia cases per patient (code 65 / BG < 70):")
spark.sql(f"""
    SELECT patient,
           SUM(CASE WHEN code = {HYPO_CODE} THEN 1 ELSE 0 END) AS hypo_events_code65,
           SUM(CASE WHEN code IN ({",".join(map(str, BG_CODES))})
                     AND value < {HYPO_MGDL} THEN 1 ELSE 0 END) AS bg_below_70
    FROM diabetes_view GROUP BY patient ORDER BY patient
""").show(80, truncate=False)
spark.stop()
