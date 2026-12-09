"""Zadanie 2 (2026-27): Spark analysis of sensor measurements.

Run on VM:
    spark-submit sensors_spark.py /user/vagrant/sensors 2>&1 | tee spark_log.txt
Arg 1 = HDFS base dir (raw CSVs are in <base>/raw). Default: /user/vagrant/sensors
Local test: spark-submit sensors_spark.py file:///path/to/base
"""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/sensors"
RAW = f"{BASE}/raw/*.csv"
OUT_PARQUET = f"{BASE}/spark_clean_parquet"

# ---- parameters of "Agg 1" (change to what the sheet says) -----------------
AGG1_DISTRICT = "Mokotow"  # district filter
AGG1_MIN_BATTERY = 20  # only trustworthy sensors (battery >= 20 %)

# ---- validity ranges used for cleaning --------------------------------------
TEMP_MIN, TEMP_MAX = -40.0, 60.0  # 999.0 = sensor error sentinel
HUM_MIN, HUM_MAX = 0.0, 100.0
PM_MIN = 0.0
BAT_MIN, BAT_MAX = 0, 100


def section(title: str) -> None:
    print(f"\n{'=' * 20} {title} {'=' * 20}", flush=True)


def main() -> None:
    spark = SparkSession.builder.appName("sensors_analysis").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # K2-1 Data load: all CSV files from HDFS raw dir -----------------------
    section("K2-1 LOAD")
    raw: DataFrame = (
        spark.read.option("header", True)
        .csv(RAW)  # everything as string first
        .withColumn("file_origin", F.input_file_name())
    )
    print("files loaded:", raw.select("file_origin").distinct().count())

    # K2-2 schema, type conversion, count ------------------------------------
    section("K2-2 SCHEMA + TYPES + COUNT")
    raw.printSchema()
    df = (
        raw.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("temperature", F.col("temperature").cast("double"))
        .withColumn("humidity", F.col("humidity").cast("double"))
        .withColumn("pm25", F.col("pm25").cast("double"))
        .withColumn("battery_level", F.col("battery_level").cast("int"))
    )
    df.printSchema()
    df.show(5, truncate=False)
    n_raw = df.count()
    print("records (raw):", n_raw)

    # K2-3 dedup + filter invalid + count ------------------------------------
    section("K2-3 DEDUP + FILTER")
    dedup = df.dropDuplicates(["event_id"])
    n_dedup = dedup.count()
    print("after dedup on event_id:", n_dedup, "| removed:", n_raw - n_dedup)

    valid_cond = (
        F.col("event_id").isNotNull()
        & F.col("sensor_id").isNotNull()
        & F.col("timestamp").isNotNull()
        & F.col("temperature").between(TEMP_MIN, TEMP_MAX)
        & F.col("humidity").between(HUM_MIN, HUM_MAX)
        & (F.col("pm25") >= PM_MIN)
        & F.col("battery_level").between(BAT_MIN, BAT_MAX)
    )
    # show what is being dropped (null -> condition is null -> dropped too)
    bad = dedup.filter(~F.coalesce(valid_cond, F.lit(False)))
    print("invalid records:", bad.count())
    bad.select(
        "event_id", "temperature", "humidity", "pm25", "battery_level"
    ).show(10, truncate=False)

    clean = dedup.filter(valid_cond).withColumn(
        "temperature_f", F.round(F.col("temperature") * 9 / 5 + 32, 1)
    )
    print("records after cleaning:", clean.count())

    # K2-4 Parquet to HDFS (1 file) ------------------------------------------
    section("K2-4 SAVE PARQUET")
    clean.coalesce(1).write.mode("overwrite").parquet(OUT_PARQUET)
    print("saved to", OUT_PARQUET)

    # K2-5 Agg 1: max pm25 with filter conditions ----------------------------
    section("K2-5 AGG1 MAX PM25")
    agg1 = clean.filter(
        (F.col("district") == AGG1_DISTRICT)
        & (F.col("battery_level") >= AGG1_MIN_BATTERY)
    ).agg(F.max("pm25").alias("max_pm25"))
    print(f"max pm25 in {AGG1_DISTRICT}, battery >= {AGG1_MIN_BATTERY}%:")
    agg1.show()

    # K2-6 Agg 2: grouping + aggregates --------------------------------------
    section("K2-6 AGG2 GROUP BY district, sensor, hour")
    agg2 = (
        clean.withColumn("hour", F.date_trunc("hour", "timestamp"))
        .groupBy("district", "sensor_id", "hour")
        .agg(
            F.count("*").alias("n_measurements"),
            F.round(F.avg("temperature"), 2).alias("avg_temp"),
            F.round(F.avg("humidity"), 2).alias("avg_humidity"),
            F.max("pm25").alias("max_pm25"),
            F.min("battery_level").alias("min_battery"),
        )
        .orderBy("district", "sensor_id", "hour")
    )
    agg2.show(50, truncate=False)

    # K2-7 View --------------------------------------------------------------
    section("K2-7 VIEWS")
    clean.createOrReplaceTempView("sensors_view")
    agg2.createOrReplaceTempView("sensors_agg_view")
    spark.sql("SHOW TABLES").show()

    # K2-8 Agg 3 using the view ----------------------------------------------
    section("K2-8 AGG3 (SQL on view)")
    spark.sql(
        """
        SELECT district,
               COUNT(*)                                   AS n_rows,
               ROUND(AVG(pm25), 2)                        AS avg_pm25,
               MAX(pm25)                                  AS max_pm25,
               SUM(CASE WHEN pm25 > 75 THEN 1 ELSE 0 END) AS n_smog_alerts
        FROM sensors_view
        GROUP BY district
        ORDER BY avg_pm25 DESC
        """
    ).show(truncate=False)
    spark.sql(
        """
        SELECT district, COUNT(*) AS n_groups, SUM(n_measurements) AS n_rows
        FROM sensors_agg_view GROUP BY district ORDER BY district
        """
    ).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
