# Task variations: same data (sensor CSV), different asks

How the 2026 sheet could change, built from what past sheets asked. Each item gives: **sheet phrase (PL)** → change → ready snippet → which past task used it.
Base solution: `README.md`, `RUNBOOK.md`, `clean/*.py`. Columns: `event_id,sensor_id,timestamp,district,temperature,humidity,pm25,battery_level`.

**Contents:** [NiFi](#1--nifi--hdfs-zadanie-1) · [Spark](#2--spark-zadanie-2) · [HBase](#3--hbase-zadanie-3) · [Combos](#4--likely-combos-full-alternative-sheets)

---

## 1 · NiFi / HDFS (Zadanie 1)

### N1 · Different computed column
*"dodać kolumnę z temperaturą w Kelwinach / indeks jakości powietrza / flagę alarmu"* → only the QueryRecord SQL changes.
```sql
SELECT *,
  CASE WHEN temperature BETWEEN -40 AND 60 THEN CAST(ROUND(temperature + 273.15, 2) AS DOUBLE) END AS temperature_k,
  CASE WHEN pm25 > 75 THEN 'ALARM' WHEN pm25 > 25 THEN 'WARN' ELSE 'OK' END  AS air_quality,
  CASE WHEN battery_level < 20 THEN true ELSE false END                     AS low_battery
FROM FLOWFILE
```
- `SELECT *` + new columns is fine, but list columns explicitly if the sheet wants a fixed order.
- Always `CAST(... AS DOUBLE)` on ROUND (otherwise Avro stores DECIMAL bytes). For decimal constants write `1.8` / `273.15`, never `9/5`.

### N2 · Filter rows: keep only valid / split valid vs invalid
*"odfiltrować błędne pomiary", "błędne rekordy zapisać do osobnego katalogu"* → QueryRecord with **2 dynamic properties = 2 relationships**.

| Property | SQL | → |
|---|---|---|
| `valid` | `SELECT * FROM FLOWFILE WHERE temperature BETWEEN -40 AND 60 AND humidity BETWEEN 0 AND 100 AND pm25 >= 0 AND battery_level BETWEEN 0 AND 100` | PutHDFS `#{hdfs.base}/valid` |
| `invalid` | `SELECT * FROM FLOWFILE WHERE NOT (temperature BETWEEN -40 AND 60 AND humidity BETWEEN 0 AND 100 AND pm25 >= 0 AND battery_level BETWEEN 0 AND 100) OR temperature IS NULL OR humidity IS NULL OR pm25 IS NULL OR battery_level IS NULL` | PutHDFS `#{hdfs.base}/invalid` |

`Include Zero Record FlowFiles = false`, so files with no invalid rows produce no empty output files. (QueryRecord is the 2026 base and a 2024 retake technique.)

### N3 · Smog alerts as a separate stream
*"pomiary z pm25 > 75 zapisać dodatkowo w katalogu alerts"* → a third QueryRecord property `alerts` = `SELECT * FROM FLOWFILE WHERE pm25 > 75` → PutHDFS `#{hdfs.base}/alerts`.

### N4 · Split per district / per sensor (one dir per value)
*"zapisać dane w podkatalogach wg dzielnicy"* → **PartitionRecord** (CSVReader + CSVRecordSetWriter):

| Property | Value |
|---|---|
| `district` (dynamic) | `/district` (RecordPath, which sets attribute `district`) |

→ PutHDFS Directory `#{hdfs.base}/by_district/${district}`. For sensors use `/sensor_id`.
The RouteOnAttribute alternative (fixed values): property `mokotow` = `${district:equals('Mokotow')}` (DeliveryCenter, Warsaw locations).

### N5 · Date in directory / filename
| Sheet phrase | Where | Value |
|---|---|---|
| "katalog z datą wczytania" | PutHDFS Directory | `#{hdfs.base}/raw/${now():format('yyyy-MM-dd')}` |
| "struktura rok/miesiąc/dzień" | PutHDFS Directory | `#{hdfs.base}/raw/${now():format('yyyy/MM/dd')}` |
| "nazwa z datą i godziną wczytania" | UpdateAttribute `filename` | `measurements_${now():format('yyyyMMdd_HHmmss_SSS')}.csv` (`_SSS` → unique, Warsaw locations) |
| "nazwa z datą z nazwy pliku" | UpdateAttribute `filename` | epoch → `format()` (base solution) |
| "prefiks z typem danych" | UpdateAttribute `filename` | `sensors_${filename}` (DeliveryCenter, F1) |

### N6 · Merge small files before HDFS
*"nie zapisywać małych plików, łączyć po co najmniej N rekordów"* → **MergeRecord** between UpdateAttribute and PutHDFS raw (CSV header written once):

| Property | Value |
|---|---|
| Record Reader / Writer | CSVReader / CSVRecordSetWriter |
| Minimum Number of Records | `1000` |
| Max Bin Age | `60 sec` (flush even if < 1000) |
| Correlation Attribute Name | `district` (only with N4: merge per district) |

The **MergeContent** variant (Binary Concatenation) duplicates CSV headers unless Header Strategy is set, so it fits headerless lines only (Diabetes, Nextbike). Theory "why small files are bad": `../2025_diabetes/README.md`.

### N7 · Different output formats
| Ask | Writer |
|---|---|
| JSON | JsonRecordSetWriter (Output Grouping: *One Line Per Object* = JSON lines) |
| CSV with `;` | CSVRecordSetWriter, Value Separator `;` |
| ORC | not in NiFi standard bundle → write ORC in Spark: `df.write.orc(...)` (DeliveryCenter) |
| compressed | PutHDFS **Compression codec** `GZIP`/`SNAPPY`, or CompressContent |
| Avro with schema from registry | AvroSchemaRegistry service + `Schema Name` (only if asked) |

### N8 · Add source filename / ingestion time as a column
*"dodać kolumnę z nazwą pliku źródłowego"* → QueryRecord (EL works inside SQL):
```sql
SELECT *, '${filename}' AS source_file, '${now():format("yyyy-MM-dd HH:mm:ss")}' AS ingested_at FROM FLOWFILE
```
Text alternative: ReplaceText, Line-by-Line, `^(.+)$` → `$1,${filename}` (also patches the header row, as in Diabetes).

### N9 · Keep the source files / read once / batch
| Ask | Change |
|---|---|
| "nie usuwać plików źródłowych" | ListFile → FetchFile (Completion Strategy `None`) instead of GetFile |
| "przenieść przetworzone pliki do archive" | FetchFile Completion Strategy `Move File`, Move Destination `/home/vagrant/archive` |
| "maks. 5 plików na raz" | GetFile Batch Size `5` |
| "co 30 s" | Run Schedule `30 sec` |
| "tylko na węźle głównym" | Scheduling → Execution `Primary node` |
| "pliki większe niż X" | GetFile Minimum File Size `1 KB` or RouteOnAttribute `${fileSize:gt(1024)}` |

### N10 · HDFS → local export (reverse flow)
*"wyeksportować dane z HDFS (parquet) do lokalnego katalogu"* → ListHDFS(Files Only) → FetchHDFS → PutFile `/home/vagrant/export` (Create Missing Directories true, Conflict replace). Script variant: `../delivery_center/`.

### N11 · Shell script inside NiFi
*"skrypt tworzący katalogi HDFS uruchamiany przez NiFi"* → ExecuteProcess, Command `/home/vagrant/exam/mkdirs.sh`, Run Schedule `1 day` (or Run Once):
```bash
#!/bin/bash
hdfs dfs -mkdir -p /user/vagrant/sensors/{raw,avro,parquet} && hdfs dfs -chmod -R 777 /user/vagrant/sensors
```
(`chmod +x`, full paths: 2024 retake, F1, Olist.)

---

## 2 · Spark (Zadanie 2)

All snippets assume `clean` (cleaned DataFrame) from `clean/spark_job.py`. Add `from pyspark.sql import Window`.

### S1 · Other aggregation granularity
```python
clean.withColumn("day", F.to_date("timestamp"))                     # per day
clean.withColumn("slot", F.window("timestamp", "15 minutes"))       # 15-min windows (Warsaw locations)
clean.withColumn("hour_of_day", F.hour("timestamp"))                # 0..23 across days
```

### S2 · Top-N / ranking
*"5 czujników z najwyższym średnim pm25"*
```python
(clean.groupBy("sensor_id", "district").agg(F.round(F.avg("pm25"), 2).alias("avg_pm25"))
      .orderBy(F.desc("avg_pm25")).limit(5).show())
```
*"najgorszy czujnik w każdej dzielnicy"* → window rank:
```python
per = clean.groupBy("district", "sensor_id").agg(F.avg("pm25").alias("avg_pm25"))
w = Window.partitionBy("district").orderBy(F.desc("avg_pm25"))
per.withColumn("rn", F.row_number().over(w)).filter("rn = 1").show()
```

### S3 · Latest reading per sensor
*"ostatni pomiar każdego czujnika"* (Warsaw locations: latest per vehicle)
```python
w = Window.partitionBy("sensor_id").orderBy(F.desc("timestamp"))
clean.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn").show()
```

### S4 · Time-series per sensor: change, moving average
```python
w = Window.partitionBy("sensor_id").orderBy("timestamp")
(clean.withColumn("pm25_diff", F.col("pm25") - F.lag("pm25").over(w))
      .withColumn("pm25_ma3", F.round(F.avg("pm25").over(w.rowsBetween(-2, 0)), 2))
      .select("sensor_id", "timestamp", "pm25", "pm25_diff", "pm25_ma3").show(20))
```

### S5 · Last N minutes relative to the data
*"pomiary z ostatnich 15 minut"*: relative to **max time in the data**, not `now()` (Warsaw locations).
```python
mx = clean.agg(F.max("timestamp")).first()[0]
clean.filter(F.col("timestamp") >= F.lit(mx) - F.expr("INTERVAL 15 MINUTES")).count()
```

### S6 · Statistics: median, stddev, percentiles
*(Diabetes)*
```python
clean.groupBy("district").agg(
    F.round(F.avg("pm25"), 2).alias("mean"),
    F.percentile_approx("pm25", 0.5).alias("median"),
    F.round(F.stddev("pm25"), 2).alias("std"),
    F.percentile_approx("pm25", [0.25, 0.75]).alias("q1_q3"),
).show(truncate=False)
```

### S7 · Buckets / categories
*"podzielić pomiary na klasy jakości powietrza"* (Nextbike occupancy buckets)
```python
cat = (F.when(F.col("pm25") <= 25, "good").when(F.col("pm25") <= 50, "moderate")
        .when(F.col("pm25") <= 75, "bad").otherwise("very_bad"))
clean.withColumn("aq", cat).groupBy("district").pivot("aq").count().na.fill(0).show()
```

### S8 · Pivot table
*"tabela: dzielnice × godziny, średnie pm25"*
```python
clean.withColumn("h", F.hour("timestamp")).groupBy("district").pivot("h").agg(F.round(F.avg("pm25"), 1)).show()
```

### S9 · Why rows are invalid (reason per row)
*"policzyć błędne rekordy wg przyczyny"*
```python
reason = (F.when(F.col("temperature").isNull() | ~F.col("temperature").between(-40, 60), "temperature")
           .when(F.col("humidity").isNull() | ~F.col("humidity").between(0, 100), "humidity")
           .when(F.col("pm25").isNull() | (F.col("pm25") < 0), "pm25")
           .when(F.col("battery_level").isNull() | ~F.col("battery_level").between(0, 100), "battery")
           .otherwise("ok"))
dedup.withColumn("reason", reason).groupBy("reason").count().show()
```

### S10 · Fill instead of drop
*"zastąpić brakujące wartości"*
```python
avg_t = dedup.agg(F.avg("temperature")).first()[0]
dedup.na.fill({"humidity": 50.0, "battery_level": 0}).fillna({"temperature": avg_t})
```

### S11 · Join with a reference table
*"dołączyć dane o czujnikach (model, data instalacji)"* (F1, Olist, DeliveryCenter joins)
```python
meta = spark.createDataFrame(
    [("S01", "Airly", 2023), ("S02", "Airly", 2024), ("S03", "Sensirion", 2022)],
    ["sensor_id", "model", "installed"])          # or spark.read.csv(".../sensors_meta.csv", header=True)
clean.join(F.broadcast(meta), "sensor_id", "left").groupBy("model").agg(F.avg("pm25")).show()
```

### S12 · Different save targets
| Ask | Code |
|---|---|
| partitioned by district | `clean.write.mode("overwrite").partitionBy("district").parquet(f"{BASE}/by_district")` |
| CSV with header | `clean.coalesce(1).write.mode("overwrite").option("header", True).csv(...)` |
| JSON | `.write.json(...)` |
| persistent SQL table | `enableHiveSupport()` + `clean.write.mode("overwrite").saveAsTable("sensors_clean")` (2020 UK accidents) |
| read back + verify | `spark.read.parquet(OUT_PARQUET).count()` |

### S13 · Read the NiFi Avro/Parquet instead of raw CSV
*"wczytać dane z katalogu parquet utworzonego w zadaniu 1"*
```python
df = spark.read.parquet(f"{BASE}/parquet")        # types already correct, temperature_f present
df = spark.read.format("avro").load(f"{BASE}/avro")   # needs --packages org.apache.spark:spark-avro_2.12:<spark ver>
```
Parquet = no package needed → prefer it.

### S14 · SQL-only variants on the view
```sql
-- hours with at least 3 alarms per district
SELECT district, date_trunc('hour', timestamp) AS h, COUNT(*) AS alarms
FROM sensors_view WHERE pm25 > 75 GROUP BY district, date_trunc('hour', timestamp)
HAVING COUNT(*) >= 3 ORDER BY alarms DESC;
-- share of alarms per district
SELECT district, ROUND(100 * AVG(CASE WHEN pm25 > 75 THEN 1 ELSE 0 END), 1) AS pct_alarm
FROM sensors_view GROUP BY district ORDER BY pct_alarm DESC;
-- sensors that need battery replacement (last reading < 20)
SELECT sensor_id, battery_level FROM (
  SELECT sensor_id, battery_level, ROW_NUMBER() OVER (PARTITION BY sensor_id ORDER BY timestamp DESC) rn
  FROM sensors_view) WHERE rn = 1 AND battery_level < 20;
```

---

## 3 · HBase (Zadanie 3)

`t = conn.table(TABLE)`, helpers `b()` and `show()` as in `clean/hbase_job.py`. Shell equivalent under each.

### H1 · Different row key designs (K3-1 answer)
| Key | When | Read pattern |
|---|---|---|
| `sensor#timestamp#event_id` (base) | "dane czujnika" | `row_prefix=b"S03#"` |
| `district#sensor#timestamp` | "dane dzielnicy" | `row_prefix=b"Wola#"` |
| `sensor#reverse_ts` | "najnowsze pomiary najpierw" | `scan(row_prefix=…, limit=5)` returns newest first |
| `yyyyMM#sensor#…` | "dane z miesiąca" (DeliveryCenter) | `row_prefix=b"202612#"` (hotspot risk → say so) |
| `salt#…` (`hash % 4`) | "rozłożyć zapis" | needs 4 scans; theory only |

Reverse timestamp:
```python
from datetime import datetime
ep = int(datetime.strptime(r["timestamp"], "%Y-%m-%d %H:%M:%S").timestamp())
key = b(f"{r['sensor_id']}#{9999999999 - ep:010d}#{r['event_id']}")
```

### H2 · Time range for one sensor
*"pomiary czujnika S03 z godziny 14"* (2024 retake key-range scan)
```python
show(list(t.scan(row_start=b"S03#2026-12-05 14", row_stop=b"S03#2026-12-05 15")))   # stop exclusive
```
`scan 'sensor_measurements', {STARTROW => 'S03#2026-12-05 14', STOPROW => 'S03#2026-12-05 15'}`

### H3 · Filter by a text column / combine filters
```python
f1 = "SingleColumnValueFilter('d','district',=,'binary:Wola',true,true)"
f2 = "SingleColumnValueFilter('d','battery_level',<,'binary:020',true,true)"
show(list(t.scan(filter=f"{f1} AND {f2}")))
show(list(t.scan(filter="SingleColumnValueFilter('d','district',=,'substring:Moko',true,true)")))   # contains
```
**pm25 > 75 cannot be filtered server-side** (`"100.0" < "75"` byte-wise) → client side:
```python
show([(k, d) for k, d in t.scan() if float(d[b"m:pm25"]) > 75])
```
or store `m:pm25` zero-padded (`f"{v:07.1f}"` → `00077.2`) and say why.

### H4 · Update 2 columns + show before/after
*"zaktualizować wartości w wybranym wierszu"* (2024 retake)
```python
k = next(t.scan(limit=1))[0]
show([(k, t.row(k))])
t.put(k, {b"m:pm25": b"10.0", b"d:battery_level": b"099"})
show([(k, t.row(k))])
```
`put 'sensor_measurements', '<key>', 'm:pm25', '10.0'`

### H5 · Versions (why `m` has VERSIONS => 3)
*"pokazać historię zmian wartości"* (2020 UK accidents `readVersions(3)`)
```python
for v in ("50.0", "60.0", "70.0"):
    t.put(k, {b"m:pm25": b(v)})
print(t.cells(k, b"m:pm25", versions=3, include_timestamp=True))   # newest first
```
`get 'sensor_measurements', '<key>', {COLUMN => 'm:pm25', VERSIONS => 3}`

### H6 · Add a column to rows matching a condition
*"dodać kolumnę alarm=TRUE dla pm25 > 75, odczytać tylko zmienione"* (Warsaw locations depot, Nextbike is_full)
```python
upd = []
for k, d in t.scan():
    if float(d[b"m:pm25"]) > 75:
        t.put(k, {b"d:alarm": b"TRUE"}); upd.append(k)
show(t.rows(upd))
show(list(t.scan(filter="SingleColumnValueFilter('d','alarm',=,'binary:TRUE',true,true)")))
```

### H7 · Delete: lowest / oldest / one column
*(Diabetes lowest, Olist oldest)*
```python
vals = sorted((float(d[b"m:pm25"]), k) for k, d in t.scan(columns=[b"m:pm25"]))
for _, k in vals[:2]:
    t.delete(k)                                     # 2 lowest pm25
old = sorted((d[b"d:timestamp"], k) for k, d in t.scan(columns=[b"d:timestamp"]))
t.delete(old[0][1])                                 # oldest (timestamp text sorts correctly)
t.delete(k, columns=[b"d:district"])                # one cell
print(t.row(k))                                     # {} if whole row gone
```
`deleteall 'sensor_measurements', '<key>'` · `delete 'sensor_measurements', '<key>', 'd:district'`

### H8 · Count / aggregate
```python
print(sum(1 for _ in t.scan(filter="KeyOnlyFilter()")))            # row count
from collections import Counter
print(Counter(d[b"d:district"].decode() for _, d in t.scan(columns=[b"d:district"])))
avg = [float(d[b"m:pm25"]) for _, d in t.scan(row_prefix=b"S03#", columns=[b"m:pm25"])]
print("avg pm25 S03:", round(sum(avg) / len(avg), 2))
```
`count 'sensor_measurements'`

### H9 · Fill empty cells from another row
*(F1)*
```python
for k, d in t.scan():
    if b"d:district" not in d:
        same = next(t.scan(row_prefix=k.split(b"#")[0] + b"#", columns=[b"d:district"]), None)
        if same:
            t.put(k, {b"d:district": same[1][b"d:district"]})
```

### H10 · Duplicates / copy row under new key
*"zduplikować pomiar z innym znacznikiem czasu"* = K3-5 base (DeliveryCenter duplicate row, Olist duplicates by prefix).
Find duplicates by key prefix:
```python
from collections import Counter
c = Counter(k.rsplit(b"#", 1)[0] for k, _ in t.scan(filter="KeyOnlyFilter()"))   # sensor#timestamp
print([p for p, n in c.items() if n > 1])
```

### H11 · Other table layouts
| Ask | Change |
|---|---|
| "3 rodziny kolumn" | `{"m": dict(max_versions=3), "d": dict(), "q": dict()}` with `q:` = quality flags (alarm, low_battery) |
| "TTL dla pomiarów" | `{"m": dict(time_to_live=86400)}` · shell `{NAME => 'm', TTL => 86400}` |
| "kompresja" | `dict(compression="SNAPPY")` (only if codec installed; else mention) |
| Java instead of Python | `../2020_uk_accidents/hbase/VehiclesHBase.java` → `javac -cp "$(hbase classpath)"` |

---

## 4 · Likely combos (full alternative sheets)

| Variant | NiFi | Spark | HBase |
|---|---|---|---|
| **A · Smog monitoring** | N1 (`air_quality`) + N3 alerts dir | S7 buckets + S14 % alarms | H6 alarm column + H3 district filter |
| **B · Battery maintenance** | N2 valid/invalid split | S9 invalid reasons + S14 last battery < 20 | H1 reverse ts (newest first) + H4 update battery |
| **C · Per-district storage** | N4 PartitionRecord + N5 date dirs | S12 partitionBy district + S2 worst sensor per district | H1 `district#sensor#ts` key + prefix scan |
| **D · Small files** | N6 MergeRecord ≥ 1000 | S13 read NiFi parquet + S1 daily agg | H7 delete lowest + H8 count |
| **E · Time series** | N8 source file column | S3 latest per sensor + S4 moving avg + S5 last 15 min | H2 time range + H5 versions |

Workflow when the sheet differs: find each ask in the tables above, paste the snippet into `clean/*.py` (constants at the top), run, check the log section. Unknown processor → `../../06_nifi_processor_mapping.md`.
