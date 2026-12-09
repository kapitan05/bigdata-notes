"""Dec 2022 sheet 3, Task 2: Olist order items + products + sellers.

Run: spark-submit olist_spark.py /user/vagrant/olist 2>&1 | tee spark_log.txt
"""

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BASE = sys.argv[1] if len(sys.argv) > 1 else "/user/vagrant/olist"
OUT = f"{BASE}_joined_parquet"
MIN_DATE = "2018-01-01"
CITIES = ["sao paulo", "rio de janeiro"]
H1 = ("2018-01-01", "2018-07-01")  # first half of 2018 [start, end)


def section(t: str) -> None:
    print(f"\n{'=' * 20} {t} {'=' * 20}", flush=True)


spark = SparkSession.builder.appName("olist").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def load(pattern: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("quote", '"')
        .option("escape", '"')
        .csv(f"{BASE}/{pattern}")
    )


section("1 LOAD")
items = load("*order_items*.csv")
products = load("*products*.csv")
sellers = load("*sellers*.csv")

section("2 SCHEMA + COUNT")
for n, d in [("items", items), ("products", products), ("sellers", sellers)]:
    print(f"--- {n}: {d.count()} rows")
    d.printSchema()

section("3 DEDUP SELLERS + JOIN + >= 2018")
print("sellers before:", sellers.count())
sellers = sellers.dropDuplicates(["seller_id"])
print("sellers after: ", sellers.count())
products = products.dropDuplicates(["product_id"])
items = items.dropDuplicates(["order_id", "order_item_id"])  # NiFi re-copies
items = items.withColumn(
    "shipping_limit_date", F.to_timestamp("shipping_limit_date", "yyyy-MM-dd HH:mm:ss")
)
joined = (
    items.join(F.broadcast(products), "product_id", "left")
    .join(F.broadcast(sellers), "seller_id", "left")
    .filter(F.col("shipping_limit_date") >= F.lit(MIN_DATE).cast("timestamp"))
)
print("joined rows (>= 2018):", joined.count())

section("4 PARQUET")
joined.coalesce(1).write.mode("overwrite").parquet(OUT)
print("written:", OUT)

section("5 MAX FREIGHT to SP / RJ, H1 2018")
(
    joined.filter(F.lower(F.trim("seller_city")).isin(CITIES))
    .filter(
        (F.col("shipping_limit_date") >= F.lit(H1[0]).cast("timestamp"))
        & (F.col("shipping_limit_date") < F.lit(H1[1]).cast("timestamp"))
    )
    .groupBy("seller_city")
    .agg(F.max("freight_value").alias("max_freight"))
    .show()
)

section("6 GROUP category, seller_city, date")
g = joined.groupBy(
    "product_category_name", "seller_city",
    F.to_date("shipping_limit_date").alias("ship_date"),
).agg(
    F.round(F.sum("freight_value"), 2).alias("total_freight"),
    F.round(F.avg("price"), 2).alias("avg_price"),
)
g.show(10, truncate=False)

section("7 VIEW")
g.createOrReplaceTempView("olist_grouped")

section("8 ROWS + AVG FREIGHT PER CATEGORY")
spark.sql("""
    SELECT product_category_name, COUNT(*) AS rows,
           ROUND(AVG(total_freight), 2) AS avg_freight
    FROM olist_grouped GROUP BY product_category_name ORDER BY rows DESC
""").show(30, truncate=False)
spark.stop()
