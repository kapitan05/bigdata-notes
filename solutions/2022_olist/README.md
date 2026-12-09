# Dec 2022 (sheet 3) · Olist Brazilian e-commerce + news.json

Sheet: `previous_tasks/2022-2023/2022-2023-3.pdf` · data: OrderList.zip = Kaggle "Brazilian E-Commerce Public Dataset by Olist" (**not in `Dane/`**); `news.json` is in `Dane/`.

**NEW here (not in other solutions)**
- NiFi: **script copies files with a prefix `ready_` every 60 s**; **GetFile regex that excludes one file** (negative lookahead); **timestamp appended before extension**; **JSON → CSV and Parquet** into the same HDFS dir.
- Spark: **dedup of a reference table** then join; **date filter `>= 2018-01-01`**; **case-insensitive city filter** (`lower(city) IN (...)`) + **half-year range**; group by **date derived from timestamp** (`to_date`).
- HBase: **delete the 2 oldest rows by a date column** (client-side sort), **insert + update using values from deleted rows**, read **only duplicate orders** (same order_id prefix, ≥ 2 items).

**Reused**: JSON→Parquet null-type trap (delivery_center `news.json`), ORC/Parquet write, view + SQL.

Data facts (Olist; verify `head -2`):
- `olist_order_items_dataset.csv`: `order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value` (`shipping_limit_date` = `2017-09-19 09:45:35`). One order can have items 1..n → "duplicates" of an order.
- `olist_products_dataset.csv`: `product_id,product_category_name,product_name_lenght,...` (sic "lenght").
- `olist_sellers_dataset.csv`: `seller_id,seller_zip_code_prefix,seller_city,seller_state` – cities lowercase without accents: `sao paulo`, `rio de janeiro`.
- "ładunek" = `freight_value`; "cena" = `price`.

## Task 1 · NiFi
```bash
mkdir -p ~/olist_src ~/in ~/scripts && cd ~/olist_src && unzip -o ~/OrderList.zip && cp ~/news.json ~/olist_src/
cat > ~/scripts/copy_ready.sh <<'EOF'
#!/bin/bash
for f in /home/vagrant/olist_src/*.csv; do
  cp "$f" "/home/vagrant/in/ready_$(basename "$f")"
done
EOF
chmod +x ~/scripts/copy_ready.sh
hdfs dfs -mkdir -p /user/vagrant/olist /user/vagrant/news_out && hdfs dfs -chmod 777 /user/vagrant/olist /user/vagrant/news_out
```
Flow (a):
```
ExecuteProcess(copy_ready.sh, 60 s) → terminate
GetFile(~/in, filter excludes orders) → UpdateAttribute(timestamp in name) → PutHDFS(/user/vagrant/olist)
```
- ExecuteProcess: Command `/home/vagrant/scripts/copy_ready.sh`, Run Schedule `60 sec`.
- GetFile: Input `/home/vagrant/in`, Keep Source `false`, File Filter (negative lookahead):
  `ready_(?!olist_orders_dataset\.csv$).*\.csv`
  Alternative: Filter `ready_.*\.csv` → RouteOnAttribute `skip` = `${filename:equals('ready_olist_orders_dataset.csv')}` → auto-terminate `skip`, continue `unmatched`.
- UpdateAttribute: `filename` = `${filename:substringBeforeLast('.')}_${now():format('yyyyMMdd_HHmmss')}.csv`
- PutHDFS: `/user/vagrant/olist`, Conflict `replace`.

Flow (b):
```
GetFile(news\.json) ─┬▶ ConvertRecord(JsonTreeReader → CSVRecordSetWriter)     → UpdateAttribute(news.csv)     → PutHDFS(/user/vagrant/news_out)
                     └▶ ConvertRecord(JsonTreeReader → ParquetRecordSetWriter) → UpdateAttribute(news.parquet) → PutHDFS(/user/vagrant/news_out)
```
- `news.json` has nested `annotation`, `metadata` → CSV writer prints them as `MapRecord[...]`. Cleaner: QueryRecord with `SELECT content, RPATH_STRING(metadata, '/status') AS status FROM FLOWFILE` before the CSV writer (optional).
- Parquet null-only `extras` issue → see delivery_center README.

Check: `hdfs dfs -ls /user/vagrant/olist /user/vagrant/news_out` (no `ready_olist_orders_dataset_*`).

## Task 2 · Spark: `spark/olist_spark.py`
```bash
spark-submit olist_spark.py /user/vagrant/olist 2>&1 | tee spark_log.txt
```
NiFi renamed files (`ready_..._<ts>.csv`) → the script reads with globs `*order_items*`, `*products*`, `*sellers*`.
**Trap**: the script copies every 60 s → a new timestamped copy lands in HDFS each minute → globs read N copies. Stop ExecuteProcess after 1 run, or delete extras (`hdfs dfs -ls /user/vagrant/olist`), or Spark `dropDuplicates(["order_id","order_item_id"])`.

## Task 3 · HBase: `hbase/olist_hbase.py`
```bash
hdfs dfs -cat '/user/vagrant/olist/*order_items*' | head -400 > ~/items.csv
~/venv/bin/python olist_hbase.py ~/items.csv 2>&1 | tee hbase_log.txt
```
Key `<order_id>#<order_item_id 2>` → all items of an order adjacent (prefix scan). CF `o` order (order_id, item, shipping_limit_date), `p` product/seller (product_id, seller_id), `m` money (price, freight_value).
