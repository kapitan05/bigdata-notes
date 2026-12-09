# 08 · My walkthrough: NiFi → Spark → HBase (step by step)

> Personal lab notes, cleaned up. Paths use the repo names (`solutions/prep_notes`, `spark_job.py`, `hbase_job.py`).
> ⚠️ = fixes verified later on the VM (not in the first walkthrough).

**Contents**
- [0 · Connect](#0--connect)
- [1 · Setup (K1-1)](#1--setup-k1-1)
- [2 · NiFi: parameter context + process group](#2--nifi-parameter-context--process-group)
- [3 · Flow 1: local CSV → HDFS raw](#3--flow-1-local-csv--hdfs-raw)
- [4 · Flow 2: raw → temperature_f → Avro + Parquet](#4--flow-2-raw--temperature_f--avro--parquet)
- [5 · Spark](#5--spark)
- [6 · HBase](#6--hbase)

---

## 0 · Connect

**From home** (Mac, via jump host `mini`):
```bash
ssh -J mini vagrant@vl04.mini.pw.edu.pl                                   # shell
ssh -N -J mini -L 9443:localhost:9443 -L 9870:localhost:9870 \
      -L 16010:localhost:16010 vagrant@vl04.mini.pw.edu.pl                # tunnel only (looks frozen = OK)
```

**Copy files to VM:**
```bash
scp -o ProxyJump=mini -r ~/bigdata/notes vagrant@vl04.mini.pw.edu.pl:~/      # Mac
scp E:\notes\solutions\prep_notes\sensor_generator vagrant@vl04.mini.pw.edu.pl:~/   # exam PC, pendrive (no ProxyJump)
scp datasets/*.csv vagrant@vl04.mini.pw.edu.pl:~/                          # lab3: data to VM, then hdfs dfs -put
```

**Services up?** All 4 must be listed (else `sudo bigdata-start`):
```bash
vagrant@node:~$ ss -ltn | grep -E ':(9443|9870|16010|8088)\b'
LISTEN 0  500  0.0.0.0:9870   0.0.0.0:*
LISTEN 0  50   0.0.0.0:9443   0.0.0.0:*
LISTEN 0  500  0.0.0.0:8088   0.0.0.0:*
LISTEN 0  128        *:16010        *:*
```

---

## 1 · Setup (K1-1)

### Check environment
```bash
bigdata-status
hdfs dfsadmin -safemode get        # must say: Safe mode is OFF
ls ~/notes/solutions/prep_notes/
```

### Start the generator
```bash
mkdir -p ~/exam/{1_nifi,2_spark,3_hbase} && cd ~/exam
cp ~/notes/solutions/prep_notes/sensor_generator . && chmod +x sensor_generator
./sensor_generator &               # prints: Output directory: /home/vagrant/sensor_input
./sensor_generator status          # "Stopped" = not started
sleep 15; ls -la ~/sensor_input | head
head -3 ~/sensor_input/measurements_*.csv | head -8
./sensor_generator pause           # no new files while building the flow
```
Check:
- [ ] new `measurements_*.csv` every ~5 s
- [ ] header = `event_id,sensor_id,timestamp,district,temperature,humidity,pm25,battery_level` (NiFi schema depends on it)

### HDFS folders
```bash
hdfs dfs -mkdir -p /user/vagrant/sensors/{raw,avro,parquet}
hdfs dfs -chmod -R 777 /user/vagrant/sensors      # avoids NiFi "Permission denied"
hdfs dfs -ls /user/vagrant/sensors
mkdir -p ~/nifi_errors                             # local VM dir, not HDFS
ls /usr/local/hadoop/etc/hadoop/core-site.xml /usr/local/hadoop/etc/hadoop/hdfs-site.xml   # NiFi needs both
history > ~/exam/1_nifi/commands.txt               # "lista poleceń konsolowych"
```

---

## 2 · NiFi: parameter context + process group

Open `http://localhost:9443/nifi` (tunnel) · at the lab `http://vl04.mini.pw.edu.pl:9443/nifi`. No login.

1. ☰ → **Parameter Contexts** → **+** → name `sensors` → Parameters tab:

   | Name | Value |
   |---|---|
   | `local.input` | `/home/vagrant/sensor_input` |
   | `hdfs.base` | `/user/vagrant/sensors` |
   | `hadoop.conf` | `/usr/local/hadoop/etc/hadoop/core-site.xml,/usr/local/hadoop/etc/hadoop/hdfs-site.xml` |

2. Drag **Process Group** (5th toolbar icon) → name `Sensors - <surname>`.
3. Right-click group → Configure → Parameter Context = `sensors` → Apply.
4. Double-click to enter (breadcrumb: `NiFi Flow » Sensors - …`).

> All paths live in one place → other folders on the sheet = change only the parameters.

**Processor basics:** drag 1st icon → filter by name → Add. Right-click → Configure → tabs *Settings · Scheduling · Properties · Relationships*. Custom property = **+**.

---

## 3 · Flow 1: local CSV → HDFS raw

```
GetFile ─success─▶ UpdateAttribute ─success─▶ PutHDFS ─failure─▶ PutFile(~/nifi_errors)
```

### 3.1 GetFile · "Read sensor CSV"
Scheduling → Run Schedule **10 sec**

| Property | Value |
|---|---|
| Input Directory | `#{local.input}` |
| File Filter | `measurements_.*\.csv` |
| Keep Source File | `false` |
| Minimum File Age | `2 sec` |
| Ignore Hidden Files | `true` |
| Batch Size | `10` |

- Filter = only finished CSVs (skips `.tmp` and `.generator.lock`).
- Keep Source File false = "bez pozostawiania źródła".
- Red error on a `#{…}` property → parameter context not assigned to the group.

### 3.2 UpdateAttribute · "Replace timestamp in name"
| Property | Value |
|---|---|
| `original.filename` | `${filename}` |
| `filename` | see below |

```
measurements_${filename:substringAfter('measurements_'):substringBefore('-'):toNumber():multiply(1000):format('yyyyMMdd_HHmmss','Europe/Warsaw')}_${filename:substringAfterLast('_')}
```
`measurements_1796467223-408821136-7_000001.csv` → `measurements_20261205_114023_000001.csv`

Connect GetFile → UpdateAttribute: hover → drag arrow → tick **success** → Add.

### 3.3 PutHDFS · "Write raw"
| Property | Value |
|---|---|
| Hadoop Configuration Resources | `#{hadoop.conf}` |
| Directory | `#{hdfs.base}/raw` |
| Conflict Resolution Strategy | `replace` |

Relationships: terminate **success**. Connect UpdateAttribute **success** → here.

### 3.4 PutFile · "Errors"
| Property | Value |
|---|---|
| Directory | `/home/vagrant/nifi_errors` |
| Create Missing Directories | `true` |

Relationships: terminate **success** + **failure**. Connect PutHDFS **failure** → here.

### 3.5 Validate
Every processor = red ■ (stopped). ⚠ = hover → usually an unconnected relationship → terminate it.

### 3.6 Test with one file
```bash
cd ~/exam && ./sensor_generator resume; sleep 6; ./sensor_generator pause
ls ~/sensor_input
```
1. GetFile → **Run Once** → queue 1+, `~/sensor_input` empty.
2. UpdateAttribute → Run Once.
3. Queue → List queue → (i) → Attributes → `filename` has the new date.
4. PutHDFS → Run Once → `hdfs dfs -ls /user/vagrant/sensors/raw`

### 3.7 Run live
1. Click empty canvas → ▶ (starts whole group).
2. `./sensor_generator resume`, wait ~30 s:
   ```bash
   hdfs dfs -ls /user/vagrant/sensors/raw | tail -3
   ls ~/sensor_input        # (nearly) empty
   hdfs dfs -cat "$(hdfs dfs -ls -C /user/vagrant/sensors/raw | tail -1)" | head -3
   ```
3. 📸 canvas: processors green + queue counters.
4. `./sensor_generator pause` before Flow 2.

---

## 4 · Flow 2: raw → temperature_f → Avro + Parquet

```
ListHDFS ─▶ FetchHDFS ─▶ QueryRecord ─with_temp─▶ UpdateAttribute(.avro) ─▶ PutHDFS(avro)
                              │
                              └─with_temp─▶ ConvertRecord(Avro→Parquet) ─▶ UpdateAttribute(.parquet) ─▶ PutHDFS(parquet)
```
Every **failure** → existing Errors PutFile.

### 4.1 ListHDFS · "List raw"
Run Schedule **10 sec**

| Property | Value |
|---|---|
| Hadoop Configuration Resources | `#{hadoop.conf}` |
| Directory | `#{hdfs.base}/raw` |
| File Filter | `measurements_.*\.csv` |
| ⚠️ **File Filter Mode** | **`Files Only`** (default lists **0 files**, silently) |

- Not `.*\.csv`: PutHDFS writes a temp `.measurements_….csv` first → half-written files.
- ListHDFS keeps state → each file once, nothing deleted.

### 4.2 FetchHDFS · "Fetch raw"
| Property | Value |
|---|---|
| Hadoop Configuration Resources | `#{hadoop.conf}` |
| HDFS Filename | `${path}/${filename}` (default) |

Connect ListHDFS **success** → FetchHDFS. FetchHDFS **failure** + **comms.failure** → Errors.

### 4.3 QueryRecord · "Add temperature_f"
**Record Reader** → Create new service → **CSVReader** → → arrow → ⚙:

| CSVReader property | Value |
|---|---|
| Schema Access Strategy | `Use 'Schema Text' Property` |
| Schema Text | JSON below |
| Treat First Line as Header | `true` |

```json
{"type":"record","name":"measurement","fields":[
 {"name":"event_id","type":["null","string"]},{"name":"sensor_id","type":["null","string"]},
 {"name":"timestamp","type":["null","string"]},{"name":"district","type":["null","string"]},
 {"name":"temperature","type":["null","double"]},{"name":"humidity","type":["null","double"]},
 {"name":"pm25","type":["null","double"]},{"name":"battery_level","type":["null","int"]}]}
```
**Record Writer** → **AvroRecordSetWriter** (defaults). Enable both with ⚡.

Other properties: Include Zero Record FlowFiles = `false`; **+** `with_temp`:
```sql
SELECT event_id, sensor_id, "timestamp", district, temperature, humidity, pm25, battery_level,
       CASE WHEN temperature BETWEEN -40 AND 60
            THEN CAST(ROUND(temperature * 1.8 + 32, 1) AS DOUBLE)
            ELSE NULL END AS temperature_f
FROM FLOWFILE
```
- `1.8` not `9/5` (integer division → 1).
- `999` error value → NULL (not 1830 °F).
- `"timestamp"` quoted = reserved word.
- ⚠️ `CAST(… AS DOUBLE)`: plain `ROUND` returns DECIMAL → Avro stores bytes.

Relationships: terminate **original**; **failure** → Errors. Connect FetchHDFS **success** → QueryRecord.

### 4.4 UpdateAttribute · "Name .avro"
`filename` = `${filename:substringBeforeLast('.')}.avro` · Connect QueryRecord **with_temp** → here.

### 4.5 PutHDFS · "Write avro"
`#{hadoop.conf}` · Directory `#{hdfs.base}/avro` · Conflict `replace` · terminate success · failure → Errors.

### 4.6 ConvertRecord · "Avro → Parquet"
- Reader → **AvroReader** (Use Embedded Avro Schema).
- Writer → **ParquetRecordSetWriter** (defaults). Enable both ⚡. failure → Errors.
- Second connection QueryRecord **with_temp** → ConvertRecord (one relationship → 2 connections = 2 copies).

### 4.7 UpdateAttribute · "Name .parquet"
`filename` = `${filename:substringBeforeLast('.')}.parquet` · Connect ConvertRecord **success** → here.

### 4.8 PutHDFS · "Write parquet"
Directory `#{hdfs.base}/parquet`, rest as 4.5.

### 4.9 Test
1. Right-click canvas → Refresh → no ⚠ (else: unconnected relationship / disabled service).
2. Select ListHDFS … both PutHDFS → ▶. Existing raw files flow through in ~10 s.
3. Check:
   ```bash
   hdfs dfs -ls /user/vagrant/sensors/avro | tail -3
   hdfs dfs -ls /user/vagrant/sensors/parquet | tail -3
   hdfs dfs -text "$(hdfs dfs -ls -C /user/vagrant/sensors/avro | tail -1)" | head -3   # temperature_f visible
   ls ~/nifi_errors                                                                       # empty
   hdfs dfs -text "/user/vagrant/sensors/avro/*.avro" | grep -m2 '"temperature":{"double":999'   # temperature_f null
   ```
4. Live: canvas → ▶ all · `./sensor_generator resume` · ~1 min · `pause` · 📸 whole canvas · repeat `-ls` for all 3 dirs.

### Common errors
| Symptom | Fix |
|---|---|
| CSVReader fails on empty number cell | Schema Access Strategy = Infer Schema (SQL unchanged) |
| QueryRecord "column not found" | header ≠ schema → `hdfs dfs -cat … \| head -1` |
| PutHDFS "Permission denied" | `hdfs dfs -chmod -R 777 /user/vagrant/sensors` |
| ListHDFS out 0, no error | File Filter Mode = Files Only |

Next: export flow (template XML + flow definition JSON) → see `solutions/prep_notes/RUNBOOK.md` §4.

---

## 5 · Spark
```bash
cp ~/notes/spark_job.py ~/exam/2_spark/ && cd ~/exam/2_spark
spark-submit spark_job.py /user/vagrant/sensors > spark_log.txt 2>&1 ; echo "exit $?"
```
Details → `solutions/prep_notes/RUNBOOK.md` §5.

---

## 6 · HBase

### 6.1 Start Thrift (exam minute ~75)
happybase → Thrift :9090, **not** started by `bigdata-start`.
```bash
hbase-daemon.sh start thrift
sleep 5; ss -ltn | grep ':9090'                         # LISTEN line
~/venv/bin/python -c 'import happybase; print("ok")'
mkdir -p ~/exam/{1_nifi,2_spark,3_hbase}
cp ~/notes/hbase_job.* ~/exam/3_hbase/
```
Import fails (no internet) → offline wheels from pendrive, or shell-only script (6.6).

### 6.2 Input
```bash
cd ~/exam/3_hbase
hdfs dfs -cat '/user/vagrant/sensors/raw/*.csv' 2>/dev/null | head -300 > sample.csv
head -3 sample.csv
```
300 real rows → script picks 12 valid. Quotes = HDFS expands `*`, not the shell.

### 6.3 Design (K3-1) – know these
- **Row key** `S03#2026-12-05 14:10:27#<event_id>`: rows sorted by key → one sensor together in time order → "read S03" = cheap prefix scan; event_id = unique.
- **Families** `m` (temperature, humidity, pm25 – read together) · `d` (district, battery, event_id, timestamp – device/technical).
- **Battery `017`**: bytes compared as text, `'9' > '20'` → zero-pad so `< 020` works.

### 6.4 Run
```bash
~/venv/bin/python hbase_job.py sample.csv > hbase_log.txt 2>&1 ; echo "exit $?"
less hbase_log.txt
```
| Section | Expect |
|---|---|
| K3-2 | table list includes `sensor_measurements` (dropped + recreated) |
| K3-3 | `inserted: 12` |
| K3-4a | full scan, 12 rows |
| K3-4b | filter `battery_level < 020` → only battery < 20 |
| K3-5 | `based on: S..#…` → new row `…-new`, pm25 ×1.1, battery −1 |
| K3-6 | prefix scan of that sensor: original + new row |

### 6.5 Screenshot (K3-6)
```bash
grep "based on" hbase_log.txt                                                  # e.g. S03
echo "scan 'sensor_measurements', {ROWPREFIXFILTER => 'S03#'}" | hbase shell -n
```

### 6.6 Plan B (no Python)
```bash
hbase shell -n hbase_job.hb > hbase_shell_log.txt 2>&1
```
