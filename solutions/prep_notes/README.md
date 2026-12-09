# 2026-27 · Sensor generator → NiFi → HDFS → Spark → HBase (step by step)

The full task text is not known. It is reconstructed from the grading criteria (K1–K3) in `previous_tasks/2026-2027/task.docx`.
Each step below is tagged with the criterion it covers. Before you start, read the real task sheet and adjust names, paths and thresholds.

**NEW here (not in other solutions)**
- NiFi: **live generator** (files every 5 s, `.tmp`→rename → filter `*.csv`), **parameter context**, rename with **epoch → date** EL, **ListHDFS→FetchHDFS** (HDFS as source), **QueryRecord computed column** (°C→°F, Calcite `1.8` not `9/5`), **schema text** in CSVReader, CSV→Avro **and** Parquet.
- Spark: **filter invalid sensor values** (sentinels 999, negatives, >100 %), dedup by `event_id`, max with 2 conditions, group by hour.
- HBase: **row-key design** `sensor#timestamp#event_id`, **zero-padded number + SingleColumnValueFilter `<`**, **new row copied from an existing one**, per-sensor **prefix scan**, **HBase-shell `.hb` script** fallback.

**▶ Likely sheet wording ↔ K criteria: `TASK_SHEET_reconstructed.md`. ▶ Exact end-to-end steps (verified on VM): `RUNBOOK.md`.** ▶ Twists (other columns, filters, keys…) with snippets: `VARIATIONS.md`. This README = explanations.

Files: `commands.sh` (all console commands) · `spark/spark_job.py` · `hbase/hbase_job.py` · `hbase/hbase_job.hb` (shell fallback) · `sample_data/` (real generator output).

## 0. Generator facts (checked by running it)
- It writes to **`$HOME/sensor_input/`**, one new file about every 5 s, named `measurements_<epochSec>-<nanos>-<pid>_<seq6>.csv`.
- Each file is first written as **`.tmp`** and then renamed to `.csv`, so NiFi must read **only `*.csv`**. The `.generator.lock` file is in the same directory.
- Header: `event_id,sensor_id,timestamp,district,temperature,humidity,pm25,battery_level`
- Example row: `...-1-4,S04,2026-12-05 10:40:23,Ursynow,12.3,36.6,44.7,43`
- 20 sensors S01..S20. Each sensor has one fixed district (S01/S11 Mokotow, S07/S17 Targówek, ...).
- **Dirty data** (about 2 % of rows each): `temperature=999.0` (error code), humidity < 0, `pm25=-5.0`, `battery_level=150`, empty cells.
- Commands: `./sensor_generator &`, then `status | pause | resume | stop`.

---
## Task 1 · NiFi (12 pkt)

### K1-1 · Start the generator and create the HDFS dirs
```bash
mkdir -p ~/exam && cd ~/exam
cp ~/notes/solutions/prep_notes/sensor_generator . && chmod +x sensor_generator
./sensor_generator &                  # prints "Output directory: /home/vagrant/sensor_input"
./sensor_generator status
ls -la ~/sensor_input | head
hdfs dfs -mkdir -p /user/vagrant/sensors/{raw,avro,parquet}
hdfs dfs -chmod -R 777 /user/vagrant/sensors        # avoids NiFi "Permission denied"
hdfs dfs -ls /user/vagrant/sensors
```
> Tip: `./sensor_generator pause` while you build the flow, so files don't pile up. `resume` when the flow is ready.

### Parameter context (lab 4 pattern)
Global menu (☰, top right) → **Parameter Contexts** → + → name `sensors`:

| name | value |
|---|---|
| `local.input` | `/home/vagrant/sensor_input` |
| `hdfs.base` | `/user/vagrant/sensors` |
| `hadoop.conf` | `/usr/local/hadoop/etc/hadoop/core-site.xml,/usr/local/hadoop/etc/hadoop/hdfs-site.xml` |

Drag a **Process Group** onto the canvas, name it `Sensors - <surname>`. Right-click it → Configure → Parameter Context = `sensors`. Double-click to enter it.

### Flow 1: files → raw (K1-2 … K1-5)
```
GetFile ──success──▶ UpdateAttribute(rename) ──success──▶ PutHDFS(raw)
                                                          └─failure──▶ LogAttribute / PutFile(errors)
```
**GetFile** "Read sensor CSV" (K1-2 cyclic + no source left, K1-3 filter)

| property | value |
|---|---|
| Input Directory | `#{local.input}` |
| File Filter | `measurements_.*\.csv` ← skips `.tmp` and the lock file |
| Keep Source File | `false` ← "bez pozostawiania źródła" |
| Minimum File Age | `2 sec` |
| Ignore Hidden Files | `true` |
| Batch Size | `10` |
| Scheduling → Run Schedule | `10 sec` ← "cykliczne" |

If "filtering" in the sheet means something more (e.g. drop empty or header-only files), add **RouteOnAttribute**: property `has_data` = `${fileSize:gt(100)}`. Route `has_data` onward and auto-terminate `unmatched`.

**UpdateAttribute** "Replace timestamp in name" (K1-4)

| property | value |
|---|---|
| `original.filename` | `${filename}` |
| `filename` | `measurements_${filename:substringAfter('measurements_'):substringBefore('-'):toNumber():multiply(1000):format('yyyyMMdd_HHmmss','Europe/Warsaw')}_${filename:substringAfterLast('_')}` |

Result: `measurements_1796467223-408821136-7_000001.csv` → `measurements_20261205_114023_000001.csv`. The epoch seconds are converted to a readable date.
Simpler variant (time of ingestion instead of time of generation): `measurements_${now():format('yyyyMMdd_HHmmss_SSS')}_${filename:substringAfterLast('_')}`.
Both expressions read the *old* attributes, so setting `original.filename` and `filename` in the same processor is fine.

**PutHDFS** "Write raw" (K1-5)

| property | value |
|---|---|
| Hadoop Configuration Resources | `#{hadoop.conf}` |
| Directory | `#{hdfs.base}/raw` |
| Conflict Resolution Strategy | `replace` |

Relationships: `success` → auto-terminate (tick "terminate"). `failure` → a PutFile with Directory `/home/vagrant/nifi_errors`, or auto-terminate.

### Flow 2: raw → +temperature column → Avro + Parquet (K1-6)
```
ListHDFS(raw) ─▶ FetchHDFS ─▶ QueryRecord ──with_temp(avro)──┬─▶ UpdateAttribute(.avro) ─▶ PutHDFS(avro)
                                                             └─▶ ConvertRecord(Avro→Parquet) ─▶ UpdateAttribute(.parquet) ─▶ PutHDFS(parquet)
```
(Simpler alternative: send GetFile `success` a second time straight into QueryRecord and skip ListHDFS/FetchHDFS. One relationship may feed many connections; each gets a copy.)

**ListHDFS**: Hadoop Conf `#{hadoop.conf}`, Directory `#{hdfs.base}/raw`, File Filter `measurements_.*\.csv`, **File Filter Mode `Files Only`** (VERIFIED on VM: default *Directories and Files* applies the regex to the `raw` dir too → lists 0 files, no error), Run Schedule `10 sec`. It keeps state, so each file is listed once and nothing is deleted.
**FetchHDFS**: Hadoop Conf `#{hadoop.conf}`. HDFS Filename keeps its default `${path}/${filename}`.

**QueryRecord** "Add temperature_f"
- Record Reader → Create new service → **CSVReader**:
  - Schema Access Strategy = `Use 'Schema Text' Property`
  - Treat First Line as Header = `true`
  - Value Separator = `,`
  - Schema Text:
```json
{"type":"record","name":"measurement","fields":[
 {"name":"event_id","type":["null","string"]},{"name":"sensor_id","type":["null","string"]},
 {"name":"timestamp","type":["null","string"]},{"name":"district","type":["null","string"]},
 {"name":"temperature","type":["null","double"]},{"name":"humidity","type":["null","double"]},
 {"name":"pm25","type":["null","double"]},{"name":"battery_level","type":["null","int"]}]}
```
- Record Writer → Create new service → **AvroRecordSetWriter**. Defaults are fine: `Inherit Record Schema`, schema embedded.
- Include Zero Record FlowFiles = `false`
- Dynamic property (+) **`with_temp`**:
```sql
SELECT event_id, sensor_id, "timestamp", district, temperature, humidity, pm25, battery_level,
       CASE WHEN temperature BETWEEN -40 AND 60
            THEN CAST(ROUND(temperature * 1.8 + 32, 1) AS DOUBLE)
            ELSE NULL END AS temperature_f
FROM FLOWFILE
```
- VERIFIED on VM: without `CAST(... AS DOUBLE)` ROUND returns DECIMAL → Avro stores `temperature_f` as **bytes** (unreadable `"\u0003«"`). With CAST → `{"double":77.4}`.
- "Poprawnie obliczona" has two traps:
  1. `9/5` is **integer division in Calcite (= 1)**, so use `1.8` or `9.0/5`.
  2. The `999.0` error code must not become 1830 °F. It gives NULL instead.
  - Kelvin variant: `temperature + 273.15`.
  - `timestamp` is a reserved word, so keep it in double quotes.
- Relationships: `with_temp` → next steps. Auto-terminate `original`. `failure` → errors.
- Enable both services: the ⚡ icon in Controller Services.

If the CSVReader complains about empty numeric cells, switch the reader to `Infer Schema`.

**UpdateAttribute** (.avro): `filename` = `${filename:substringBeforeLast('.')}_${now():format('yyyyMMdd')}.avro`
**PutHDFS**: Directory `#{hdfs.base}/avro`, Conflict `replace`.

**ConvertRecord** "Avro→Parquet":
- Record Reader = **AvroReader** (Schema Access = `Use Embedded Avro Schema`)
- Record Writer = **ParquetRecordSetWriter**

**UpdateAttribute** (.parquet): `filename` = `${filename:substringBeforeLast('.')}_${now():format('yyyyMMdd')}.parquet`
**PutHDFS**: Directory `#{hdfs.base}/parquet`.

Optional: a **LogAttribute** or **PutFile** on every `failure`, going to `/home/vagrant/nifi_errors` (dead-letter, as in the lab).

### K1-7 … K1-9 · Run, validate, export
1. Click an empty spot on the canvas, then ▶ Start in the Operate palette. Run `./sensor_generator resume`.
2. Wait about 1 min: the queues move and the counters (In/Out) grow.
3. Check:
```bash
ls ~/sensor_input                                   # only fresh/.tmp files left (GetFile consumes)
hdfs dfs -ls -R /user/vagrant/sensors | head -30
hdfs dfs -count /user/vagrant/sensors/{raw,avro,parquet}
hdfs dfs -cat "$(hdfs dfs -ls -C /user/vagrant/sensors/raw | tail -1)" | head -5
hdfs dfs -text "$(hdfs dfs -ls -C /user/vagrant/sensors/avro | tail -1)" | head -3   # shows temperature_f
```
4. Screenshots: the whole canvas with all processors started; the `hdfs dfs -ls -R` output; the file contents.
5. Export:
   - Select all (Ctrl+A) → Operate palette → **Create template**, name `IMIE_NAZWISKO_NRINDEKSU`.
   - ☰ → Templates → download the XML.
   - Also: right-click the process group → **Download flow definition** (JSON).
6. `./sensor_generator stop`

---
## Task 2 · Spark (12 pkt): `spark/spark_job.py`
```bash
cd ~/exam
spark-submit ~/notes/solutions/prep_notes/spark/spark_job.py /user/vagrant/sensors 2>&1 | tee spark_log.txt
grep -A30 "=====" spark_log.txt | less                  # result sections
hdfs dfs -ls /user/vagrant/sensors/spark_clean_parquet   # 1 part file + _SUCCESS
```
| Criterion | What the code does |
|---|---|
| K2-1 | `spark.read.option("header",True).csv(base/raw/*.csv)` + `input_file_name()` (number of merged files) |
| K2-2 | `printSchema()` before and after the casts (`to_timestamp`, double, int); `count()` |
| K2-3 | `dropDuplicates(["event_id"])`, then the range filter (temp −40..60, humidity 0..100, pm25 ≥ 0, battery 0..100, NOT NULL); prints the invalid rows and the counts |
| K2-4 | `coalesce(1).write.mode("overwrite").parquet(...)` |
| K2-5 | `max(pm25)` with the filter `district='Mokotow' AND battery_level>=20`. **Change it to the sheet's condition** (constants at the top of the file) |
| K2-6 | `groupBy(district, sensor_id, hour)` → count, avg temp, avg hum, max pm25, min battery |
| K2-7 | `createOrReplaceTempView("sensors_view")` + `sensors_agg_view` |
| K2-8 | `spark.sql(...)` on the view: per district count, avg/max pm25, number of smog alerts (pm25 > 75) |

If `spark-submit` runs on YARN and the input paths fail, add `--master local[*]`. HDFS paths without a scheme go to the default FS (hdfs://localhost:8020).

---
## Task 3 · HBase (11 pkt)
Design (**K3-1**, justify this in the README or orally):
- row key `S07#2026-12-05 10:40:33#<event_id>`. One sensor's rows are contiguous and sorted by time, so "read the data of a selected sensor" is a prefix scan. It is unique thanks to event_id.
- CF `m` = measurements (temperature, humidity, pm25), read together. CF `d` = device/technical (district, battery_level, event_id, timestamp, file_origin).
- `battery_level` is zero-padded (`023`) because HBase compares bytes. Unpadded, `'9' > '20'`.

**Python** (HappyBase, lab 5):
```bash
hbase-daemon.sh start thrift            # not started by bigdata-start; check: ss -ltn | grep :9090
hdfs dfs -cat '/user/vagrant/sensors/raw/*.csv' 2>/dev/null | head -300 > ~/exam/sample.csv
python3 -m venv ~/venv && ~/venv/bin/pip install happybase     # offline: see 00_vm_access.md §5
~/venv/bin/python ~/notes/solutions/prep_notes/hbase/hbase_job.py ~/exam/sample.csv 2>&1 | tee hbase_log.txt
```
**No-Python fallback** (HBase shell):
```bash
hbase shell -n ~/notes/solutions/prep_notes/hbase/hbase_job.hb 2>&1 | tee hbase_shell_log.txt
```
| Criterion | Code |
|---|---|
| K3-2 | `delete_table(disable=True)` if the table exists, then `create_table` |
| K3-3 | `batch()` put of 12 valid rows (half of them low battery) |
| K3-4 | `scan()` all rows + `SingleColumnValueFilter('d','battery_level',<,'binary:020',true,true)` |
| K3-5 | `row()` existing → copy dict → new timestamp/event_id, pm25 ×1.1, battery −1 → put under a new key |
| K3-6 | `scan(row_prefix=<sensor of K3-5>#)` (printed as "based on : S03#…") → screenshot of `scan 'sensor_measurements', {ROWPREFIXFILTER => 'S03#'}` |

---
## Deliverables (zip `NAZWISKO_IMIE_NRINDEKSU.zip`)
```
exam/
  1_nifi/   commands.txt, IMIE_NAZWISKO_NRINDEKSU.xml (template), flow.json, nifi_flow.png, hdfs_ls.png, csv_content.png
  2_spark/  spark_job.py, spark_log.txt, README.md (why each cleaning rule)
  3_hbase/  hbase_job.py, hbase_log.txt, hbase_shell.png
  OSWIADCZENIE.txt  (if required)
```
