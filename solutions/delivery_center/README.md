# DeliveryCenter + news.json / pokemon.json (Dec 2022, Dec 2023 ×2, Dec 2024, Jan 2025)

This is the most repeated sheet. It came up 5 times with almost identical wording, so learn it whole.
Data: `previous_tasks/Dane/DeliveryCenter.zip`, `news.json`, `pokemon.json`.

**NEW here (not in other solutions)**
- HDFS/NiFi: **script that exports HDFS → local** (`hdfs dfs -get`, ExecuteProcess) or ListHDFS→FetchHDFS→PutFile; **RouteOnAttribute by filename** (orders → facts, rest → reference); GetFile **no-keep**; JSON → **Avro + Parquet** with date in name; Parquet **null-type field** trap.
- Spark: **dirty reference data** (duplicated stores, ISO-8859-1), **12-hour AM/PM timestamp** parse, **"last month" computed from data**, **broadcast join**, **ORC** output.
- HBase: **date-prefixed key → month prefix scan**, **zero a value + duplicate row with today's date**, split amount, delete oldest.

## Data traps (checked in the real files)
- `stores.csv` contains **every store twice** (1901 rows, 951 ids). Without `dropDuplicates(["store_id"])` the join doubles every order. The sheet only asks to dedup `channels`; dedupe both and say why.
- `stores.csv` is **not UTF-8**, so read it with `encoding=ISO-8859-1`. Store names also have trailing spaces.
- `channels.csv` (40 rows) has no real duplicates, but the dedup is still required.
- `orders.csv` is 90 MB, 369k rows, months 2021-01..2021-04 → "last month" = 2021-04, "first month" = 2021-01.
- `order_status` ∈ {FINISHED, CANCELED} (one L, although the 2024 sheet writes "CANCELLED"). `channel_type` ∈ {OWN CHANNEL, MARKETPLACE}. `store_segment` ∈ {FOOD, GOOD}.
- `order_moment_created` looks like `1/1/2021 12:01:36 AM`, so parse it with `to_timestamp(col, "M/d/yyyy h:mm:ss a")`.
- `news.json` is JSON Lines (one object per line). Its `extras` field is always null, and that can break the Parquet writer (see below).

## Task 1 · NiFi
```bash
mkdir -p ~/kol_input ~/export ~/scripts && cd ~/kol_input
unzip ~/DeliveryCenter.zip && cp ~/news.json .         # files copied by scp beforehand
hdfs dfs -mkdir -p /user/vagrant/facts /user/vagrant/reference /user/vagrant/json_out
hdfs dfs -put -f ~/kol_input/stores.csv /user/vagrant/reference/
rm ~/kol_input/stores.csv        # otherwise flow (a)ii uploads it again (harmless; replace)
hdfs dfs -chmod -R 777 /user/vagrant/facts /user/vagrant/reference /user/vagrant/json_out
cat > ~/scripts/export_reference.sh <<'EOF'
#!/bin/bash
rm -rf /home/vagrant/export && mkdir -p /home/vagrant/export
/usr/local/hadoop/bin/hdfs dfs -get /user/vagrant/reference/* /home/vagrant/export/
EOF
chmod +x ~/scripts/export_reference.sh && ~/scripts/export_reference.sh && ls ~/export
```
Parameter context: `hadoop.conf` (as in 00_vm_access), `in` = `/home/vagrant/kol_input`.

### Flow (a) CSV
```
ExecuteProcess(export_reference.sh, every 60 s)  → success: auto-terminate      (a.i)

GetFile(*.csv, keep=false) → RouteOnAttribute ─orders──▶ UpdateAttribute(ts name) → PutHDFS(/facts)     (a.ii/iii)
                                              └unmatched▶ PutHDFS(/reference)
```
- **ExecuteProcess**: Command `/home/vagrant/scripts/export_reference.sh`, Run Schedule `60 sec`, Redirect Error Stream `true`.
  - NiFi-only alternative: `ListHDFS(/user/vagrant/reference)` → `FetchHDFS` → `PutFile(/home/vagrant/export, Conflict = replace, Create Missing Directories = true)`.
- **GetFile**: Input Dir `#{in}`, File Filter `.*\.csv`, Keep Source File `false`.
- **RouteOnAttribute** (Route to Property name): `orders` = `${filename:equals('orders.csv')}`
- **UpdateAttribute**: `filename` = `orders_${now():format('yyyyMMdd_HHmmss')}.csv`
- **PutHDFS** ×2: `/user/vagrant/facts` and `/user/vagrant/reference`, Conflict `replace`, Hadoop conf `#{hadoop.conf}`.

### Flow (b) JSON
```
GetFile(news.json) ─┬▶ ConvertRecord(JsonTreeReader→AvroRecordSetWriter)    → UpdateAttribute(news_<date>.avro)    → PutHDFS(/json_out)
                    └▶ ConvertRecord(JsonTreeReader→ParquetRecordSetWriter) → UpdateAttribute(news_<date>.parquet) → PutHDFS(/json_out)
```
- **GetFile**: File Filter `news\.json` (or `pokemon\.json`), Keep Source `false`.
- Both converts share one **JsonTreeReader** (Infer Schema). Writers: AvroRecordSetWriter, ParquetRecordSetWriter.
- `filename` = `${filename:substringBefore('.')}_${now():format('yyyyMMdd')}.avro` / `.parquet` ("z uwzględnieniem daty konwersji").
- If Parquet fails because the field is null-only (`extras`): put a **QueryRecord** in front with `SELECT content, annotation, metadata FROM FLOWFILE`, or set the reader's schema explicitly.

Validation:
```bash
hdfs dfs -ls -R /user/vagrant/facts /user/vagrant/reference /user/vagrant/json_out
hdfs dfs -text /user/vagrant/json_out/news_*.avro | head -2
ls -la ~/export ~/kol_input
```

## Task 2 · Spark: `spark/delivery_spark.py`
```bash
spark-submit delivery_spark.py /user/vagrant 2>&1 | tee spark_log.txt
```
Covers steps 1–8. The `USE_LAST_MONTH` flag switches between the "ostatni" and "pierwszy" month versions of the sheet.
Step 6 groups by segment, channel_type, status and day. The 2024 sheet drops the day, so remove `order_created_day` if yours does too.

## Task 3 · HBase: `hbase/delivery_hbase.py`
- Row key `yyyymmdd#order_id`, so "orders from month X" is the prefix scan `row_prefix=b"202101"`, and a time window is `row_start` / `row_stop`.
- Column families: `o` order, `s` store, `c` channel (denormalized: the join result).
- Variants by year:
  - 2024/25: set the amount to 0 and duplicate the row with today's date, then read the whole table.
  - 2023: split 90/10 and read only the duplicates (filter on `o:duplicate_of`).
  - 2022: delete the 2 oldest rows, insert one row, update one row.
