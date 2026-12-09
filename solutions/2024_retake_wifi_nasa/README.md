# Jan 2024 (retake) · NYC WiFi hotspots + NASA meteorites · **Hive**

Sheet: `previous_tasks/2023-2024/2023-2024-3.docx` · data: `previous_tasks/Dane/WIFI.csv`, `WIFI.json`, `NASA.json`

**NEW here (not in other solutions)**
- NiFi: **ExecuteProcess runs a shell script that creates HDFS dirs + uploads a file** (HDFS commands from NiFi); JSON→Avro with **inferred schema**; JSON→CSV with **flattening nested field** (QueryRecord).
- **Hive (only sheet with HQL)**: CREATE TABLE + skip header, LOAD DATA INPATH, GROUP BY queries, **2-D grid** with `ROUND(lat), ROUND(lon)`, beeline log.
- Spark: **sum of a column**, **2-D grid count materialized to HDFS**, **min/max per group with date filter → temp view**.
- HBase: **row-key design for key-range scan** (`row_start`/`row_stop`), **update 2 columns** in one row.

**Reused**: PutHDFS, CSV reading in Spark, HappyBase create-or-replace.

Data facts (checked):
- `WIFI.csv`: header `BORO,the_geom,OBJECTID,TYPE,PROVIDER,NAME,LOCATION,LAT,LON,X,Y,LOCATION_T,REMARKS,CITY,SSID,SOURCEID,ACTIVATED,BOROCODE,BORONAME,NTACODE,NTANAME,COUNDIST,POSTCODE,BOROCD,CT2010,BOROCT2010,BIN,BBL,DOITT_ID`; quoted fields with commas (REMARKS); `ACTIVATED` = `11/21/2017 12:00:00 AM +0000`.
- `WIFI.json` = **Socrata export** `{"meta":{...},"data":[[...],[...]]}` → inferred schema = **1 big nested record** (that is OK for "automatic schema detection"; mention it).
- `NASA.json` = JSON array, fields `name,id,nametype,recclass,mass,fall,year,reclat,reclong,geolocation{type,coordinates}`; `year` = `1880-01-01T00:00:00.000`; some mass/reclat missing.

## Task 1 · NiFi
```bash
mkdir -p ~/in_wifi ~/scripts && cp ~/WIFI.json ~/WIFI.csv ~/NASA.json ~/in_wifi/
cat > ~/scripts/hdfs_prep.sh <<'EOF'
#!/bin/bash
H=/usr/local/hadoop/bin/hdfs
$H dfs -mkdir -p /user/vagrant/avro_data /user/vagrant/csv_data
$H dfs -put -f /home/vagrant/in_wifi/WIFI.csv /user/vagrant/csv_data/
$H dfs -chmod -R 777 /user/vagrant/avro_data /user/vagrant/csv_data
echo "done $(date)"
EOF
chmod +x ~/scripts/hdfs_prep.sh
```
```
ExecuteProcess(hdfs_prep.sh, run once: Run Schedule 1 day / start→stop)      → success: LogAttribute/terminate

GetFile(WIFI\.json, keep=true) → ConvertRecord(JsonTreeReader[Infer] → AvroRecordSetWriter) → UpdateAttribute(WIFI.avro) → PutHDFS(/avro_data)

GetFile(NASA\.json, keep=true) → QueryRecord(flatten) → UpdateAttribute(NASA.csv) → PutHDFS(/csv_data)
```
| Processor | Properties |
|---|---|
| ExecuteProcess | Command `/home/vagrant/scripts/hdfs_prep.sh`, Run Schedule `1 day` (runs once at start), Redirect Error Stream `true` |
| GetFile ×2 | Input `/home/vagrant/in_wifi`, Filter `WIFI\.json` / `NASA\.json`, Keep Source `true` |
| ConvertRecord | JsonTreeReader (Schema Access **Infer Schema**) → AvroRecordSetWriter |
| QueryRecord | JsonTreeReader → CSVRecordSetWriter (Include Header `true`); property `flat` = `SELECT name, id, nametype, recclass, mass, fall, "year", reclat, reclong FROM FLOWFILE`; connect `flat` relationship |
| UpdateAttribute | `filename` = `${filename:substringBefore('.')}.avro` / `.csv` |
| PutHDFS ×2 | `/user/vagrant/avro_data`, `/user/vagrant/csv_data`, Conflict `replace` |

Why QueryRecord: CSV cannot hold the nested `geolocation`; without it the column contains `MapRecord[...]`.
Check: `hdfs dfs -ls -R /user/vagrant/avro_data /user/vagrant/csv_data; hdfs dfs -cat /user/vagrant/csv_data/NASA.csv | head -3`.

## Task 2a · Hive: `hive/nasa.hql`
```bash
hdfs dfs -cp -f /user/vagrant/csv_data/NASA.csv /user/vagrant/nasa_load.csv   # LOAD moves the file
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f nasa.hql 2>&1 | tee hive_log.txt
```
## Task 2b · Spark: `spark/wifi_spark.py`
```bash
spark-submit wifi_spark.py /user/vagrant/csv_data 2>&1 | tee spark_log.txt
```
## Task 3 · HBase: `hbase/wifi_hbase.py`
```bash
~/venv/bin/python wifi_hbase.py ~/in_wifi/WIFI.csv 2>&1 | tee hbase_log.txt
```
Key `<BORO>#<OBJECTID 7-digit>` → `BK#0010321`. Range "Brooklyn objects 10300–10400" = `row_start=b"BK#0010300", row_stop=b"BK#0010400"` (stop exclusive). CFs as in lab 5: `id` (name, ssid, provider, type), `location` (lat, lon, address, city), `admin` (activated, coundist, bin).
