"""DeliveryCenter Spark task (2022-23, 2023-24 x2, 2024-25 x2 – nearly identical).

Run:
    spark-submit delivery_spark.py /user/vagrant 2>&1 | tee spark_log.txt
Arg 1 = HDFS base with facts/ (orders*.csv) and reference/ (stores.csv, channels.csv).

Data facts: stores.csv is ISO-8859-1 and duplicated x2;
orders 2021-01..2021-04 (last month = 4, first = 1);
order_status in {FINISHED, CANCELED}; channel_type in {OWN CHANNEL, MARKETPLACE};
store_segment in {FOOD, GOOD}; order_moment_created like "1/1/2021 12:01:36 AM".
"""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant"
ORDERS = f"{BASE}/facts/orders*.csv"  # NiFi added timestamp to the name
STORES = f"{BASE}/reference/stores.csv"
CHANNELS = f"{BASE}/reference/channels.csv"
OUT_ORC = f"{BASE}/output/orders_joined_orc"

# "ostatni miesiąc" -> True ; "pierwszy miesiąc" -> False
USE_LAST_MONTH = True


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


def read_csv(spark: SparkSession, path: str, enc: str = "UTF-8") -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("encoding", enc)
        .csv(path)
    )


def main() -> None:
    spark = SparkSession.builder.appName("delivery_center").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. load ------------------------------------------------------------------
    section("1 LOAD")
    orders = read_csv(spark, ORDERS)
    stores = read_csv(spark, STORES, "ISO-8859-1")  # not UTF-8!
    channels = read_csv(spark, CHANNELS)

    # 2. headers + counts ------------------------------------------------------
    section("2 HEADERS + COUNTS")
    for name, df in [("orders", orders), ("stores", stores), ("channels", channels)]:
        print(f"--- {name}: {df.count()} rows")
        df.printSchema()
        df.show(3, truncate=False)

    # 3. dedup channels + join orders of last/first month ----------------------
    section("3 DEDUP + JOIN")
    ch_dedup = channels.dropDuplicates(["channel_id"])
    print("channels before/after dedup:", channels.count(), ch_dedup.count())
    # TRAP: stores.csv contains every store twice (1901 rows, 951 ids) ->
    # without dedup the join doubles every order
    st_dedup = stores.dropDuplicates(["store_id"])
    print("stores before/after dedup:", stores.count(), st_dedup.count())

    ym = orders.select(
        (F.col("order_created_year") * 100 + F.col("order_created_month")).alias("ym")
    )
    target = ym.agg(F.max("ym") if USE_LAST_MONTH else F.min("ym")).first()[0]
    print("selected month (yyyymm):", target)
    orders_m = orders.filter(
        F.col("order_created_year") * 100 + F.col("order_created_month") == target
    )
    joined = (
        orders_m.join(F.broadcast(st_dedup), "store_id", "inner")
        .join(F.broadcast(ch_dedup), "channel_id", "inner")
        .withColumn(
            "order_created_ts",
            F.to_timestamp("order_moment_created", "M/d/yyyy h:mm:ss a"),
        )
    )
    print("joined rows:", joined.count())

    # 4. ORC ---------------------------------------------------------------------
    section("4 SAVE ORC")
    joined.write.mode("overwrite").orc(OUT_ORC)
    print("saved:", OUT_ORC)

    # 5. max amount CANCELED + OWN CHANNEL -----------------------------------------
    section("5 MAX CANCELED / OWN CHANNEL")
    joined.filter(
        (F.col("order_status") == "CANCELED") & (F.col("channel_type") == "OWN CHANNEL")
    ).agg(F.max("order_amount").alias("max_order_amount")).show()

    # 6. group by segment, channel type, status, day -------------------------------
    section("6 GROUP BY")
    grouped = (
        joined.groupBy(
            "store_segment", "channel_type", "order_status", "order_created_day"
        )
        .agg(
            F.round(F.sum("order_amount"), 2).alias("total_amount"),
            F.max("order_delivery_cost").alias("max_delivery_cost"),
        )
        .orderBy("store_segment", "channel_type", "order_status", "order_created_day")
    )
    grouped.show(20, truncate=False)

    # 7. view ------------------------------------------------------------------
    section("7 VIEW")
    grouped.createOrReplaceTempView("orders_grouped_view")
    joined.createOrReplaceTempView("orders_joined_view")
    spark.sql("SHOW TABLES").show()

    # 8. count + avg per segment (on the view) ---------------------------------
    section("8 SQL ON VIEW")
    # rows of the grouped view + avg of its total_amount per segment
    spark.sql(
        """
        SELECT store_segment, COUNT(*) AS n_rows, ROUND(AVG(total_amount), 2) AS avg_amount
        FROM orders_grouped_view GROUP BY store_segment ORDER BY store_segment
        """
    ).show()
    # variant: avg single order value per segment
    spark.sql(
        """
        SELECT store_segment, COUNT(*) AS n_orders, ROUND(AVG(order_amount), 2) AS avg_order
        FROM orders_joined_view GROUP BY store_segment ORDER BY store_segment
        """
    ).show()

    spark.stop()


if __name__ == "__main__":
    main()
