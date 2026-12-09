# 03 · PySpark cheat sheet

## Run + log
```bash
spark-submit app.py arg1 2>&1 | tee spark_log.txt            # deliverable = code + log
spark-submit --master local[*] app.py                           # if YARN is a problem
spark-submit --master yarn --deploy-mode client app.py
pyspark                                                         # interactive shell, `spark` already exists
```
Paths without a scheme go to HDFS (`/user/vagrant/x`). Local file: `file:///home/vagrant/x.csv`.
Inside the script: `spark.sparkContext.setLogLevel("WARN")` keeps the log readable.

## Skeleton
```python
import sys
from pyspark.sql import SparkSession, functions as F, Window
spark = SparkSession.builder.appName("exam").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
```

## Read / write
```python
df = (spark.read.option("header", True).option("inferSchema", True)
      .option("sep", ",")            # ";" for semicolon CSV
      .option("encoding", "ISO-8859-1")   # if not UTF-8
      .csv("/user/vagrant/dir/*.csv"))    # many files -> one DF (also a list of paths)
spark.read.json(path)                     # JSON lines; add .option("multiLine", True) for an array/pretty JSON
spark.read.parquet(p); spark.read.orc(p); spark.read.format("avro").load(p)  # avro needs the spark-avro package
df.write.mode("overwrite").parquet(p)     # .orc(p) .csv(p, header=True) .json(p)
df.coalesce(1).write.mode("overwrite").parquet(p)   # "1 plik"
df.write.partitionBy("district").parquet(p)
df.write.mode("overwrite").saveAsTable("db.tbl")    # SQL table (Hive metastore) – "tabela sql"
```

## Inspect (always print → log)
```python
df.printSchema(); df.columns; df.dtypes
df.show(5, truncate=False); df.count()
df.describe("x").show()          # count mean stddev min max
df.summary().show()              # + 25% 50% 75%
df.select(F.input_file_name()).distinct().count()   # number of merged files
```

## Types + cleaning
```python
df = (df.withColumn("x", F.col("x").cast("double"))          # "int" "long" "string" "boolean"
        .withColumn("ts", F.to_timestamp("time", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("ts2", F.to_timestamp("t", "M/d/yyyy h:mm:ss a"))   # 1/1/2021 12:01:36 AM
        .withColumn("d", F.to_date("ts"))
        .withColumnRenamed("old", "new")
        .withColumn("file_origin", F.input_file_name()))
df.dropDuplicates()                    # whole-row
df.dropDuplicates(["id"])              # by key
df.dropna(subset=["lat", "lon"])       # missing values
df.na.fill({"x": 0})
df.filter(F.col("x").between(0, 100) & F.col("y").isNotNull())
df.filter((F.col("lat") >= 51.5) & (F.col("lat") <= 52.5))
df.filter(F.col("status").isin("CANCELED", "FAILED"))
df.filter(F.col("name").like("acen%"))   # .rlike("^1\\d{2}$")
df.orderBy("ts")  /  df.orderBy(F.desc("x"))
```
`spark.sql.ansi.enabled` (Spark 4 default = true): a bad cast throws an error. Use `F.expr("try_cast(x AS double)")` if needed.

## Columns / expressions
```python
F.when(F.col("x") > 75, "high").when(F.col("x") > 25, "mid").otherwise("low")
F.round(F.col("a") / F.col("b") * 100, 2)
F.year("ts"), F.month("ts"), F.dayofmonth("ts"), F.hour("ts"), F.dayofweek("ts"), F.date_format("ts","yyyy-MM")
F.date_trunc("hour", "ts")  F.current_timestamp()  F.lit(1)  F.concat_ws("#", "a", "b")
F.round("lat", 0)      # 2D grid: groupBy(F.round("lat"), F.round("lon"))
F.size("arr")  F.explode("arr")  F.col("struct.field")
```

## Aggregations
```python
df.groupBy("a", "b").agg(F.count("*").alias("n"), F.sum("x").alias("sum_x"),
                         F.avg("x"), F.max("x"), F.min("x"), F.stddev("x"),
                         F.countDistinct("id"),
                         F.percentile_approx("x", 0.5).alias("median"))
df.agg(F.max("x")).first()[0]          # scalar
df.groupBy("a").pivot("b").count()      # 2D grid / crosstab
# buckets: (0-25], (25-50], ...
df.withColumn("bucket", F.when(F.col("p") <= 25, "0-25").when(F.col("p") <= 50, "25-50")
              .when(F.col("p") <= 75, "50-75").when(F.col("p") <= 90, "75-90").otherwise("90-100")) \
  .groupBy("bucket").count().orderBy("bucket").show()
```

## Joins
```python
a.join(b, "key", "inner")                       # left, right, outer, left_anti, left_semi
a.join(b, a.k == b.k2, "left").drop(b.k2)
a.join(F.broadcast(small), "key")               # small reference table
```
Check: `count` before and after the join. If it grew, the reference table has duplicate keys.

## Window functions
```python
w = Window.partitionBy("vehicle_id").orderBy(F.desc("ts"))
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")   # latest position per vehicle
df.withColumn("prev", F.lag("x").over(Window.partitionBy("id").orderBy("ts")))
# time windows (tumbling 15 min)
df.groupBy(F.window("ts", "15 minutes")).agg(F.countDistinct("vehicle_id").alias("active")) \
  .select("window.start", "window.end", "active").orderBy("start").show(truncate=False)
# "last 15 min" relative to the newest record in the data
mx = df.agg(F.max("ts")).first()[0]
df.filter(F.col("ts") >= F.lit(mx) - F.expr("INTERVAL 15 MINUTES")).groupBy("line").agg(F.countDistinct("vehicle_id"))
```

## SQL views
```python
df.createOrReplaceTempView("v")          # "widok dostępny z poziomu Spark SQL"
df.createOrReplaceGlobalTempView("gv")   # -> global_temp.gv
spark.sql("SELECT a, COUNT(*) n, AVG(x) FROM v GROUP BY a ORDER BY n DESC").show()
spark.sql("SHOW TABLES").show()
spark.catalog.listTables()
```

## Recipes by past sheet
| Sheet | Key ops |
|---|---|
| UK accidents 2020 | `groupBy("Day_of_Week").avg("Number_of_Casualties")`; police attended → `saveAsTable`; max speed per day × casualty type (join Accidents+Casualties on `Accident_Index`) → write CSV |
| F1 2022 | join results+races (`raceId`)+drivers (`driverId`); avg `fastestLapSpeed` for `year in (2008,2009)` (cast!); groupBy nationality, year, name → sum points, max speed |
| DeliveryCenter | see `solutions/delivery_center` |
| Olist 2022 | dedup sellers; join items+products+sellers; `filter(shipping_limit_date >= '2018-01-01')`; max `freight_value` where `seller_city` in ('sao paulo','rio de janeiro') & H1 2018 |
| WIFI 2024 (Hive+Spark) | sum `COUNDIST`; grid `round(LAT),round(LON)` count → write; min/max BIN per PROVIDER where `ACTIVATED < 2017-12-31` (`to_timestamp("ACTIVATED","MM/dd/yyyy hh:mm:ss a Z")`, or take substring 0..10 and `to_date("MM/dd/yyyy")`) |
| Locations 2025 | union CSVs; dropna lat/lon; Warsaw bbox; to_timestamp; latest per vehicle (window row_number); active in last 15 min; `F.window("ts","15 minutes")` |
| Nextbike 2025 | filter `is_renting`; occupancy = bikes/(bikes+docks)*100; `is_full = bikes >= docks`; bucket counts |
| Diabetes 2025 | read tab-separated (`sep="\t"`, no header → `toDF("date","time","code","value","file_origin")`); stats for codes 58/60/62 (pre-meal) vs 59/61/63 (post-meal) with `describe` + median; hypoglycemia = code 65 or value < 70 |
| Sensors 2026 | see `solutions/prep_notes` |
