# Dec 2022 (sheet 1) · Formula 1 (Kaggle cjgdev) + sample.json

Sheet: `previous_tasks/2022-2023/2022-2023-1.pdf` · data: **not in `Dane/`** (Kaggle "formula-1-race-data-19502017"; get at home if you want to rehearse).

**NEW here (not in other solutions)**
- NiFi: **ExecuteProcess running an unzip script every 60 s** (script, not UnpackContent); pick 3 specific files with a regex; JSON→Avro with **file type + current date in name**.
- Spark: **3-way join** with **column-name collisions** (`name`, `time`, `number`, `url` exist in several files → rename before join, otherwise Parquet write fails "duplicate column"); `\N` as null marker; **avg of filtered years** (`isin(2008, 2009)`); groupBy 3 keys with sum + max; aggregation **on a view**.
- HBase: **find empty cells** (compare row's columns with the expected set) and **fill them from another row**; re-read **only updated rows** (`table.rows(keys)`).

**Reused**: PutHDFS (sensors), view + SQL (sensors), parquet write.

Data facts (Kaggle cjgdev F1 1950–2017; verify with `head -2`):
- `results.csv`: `resultId,raceId,driverId,constructorId,number,grid,position,positionText,positionOrder,points,laps,time,milliseconds,fastestLap,rank,fastestLapTime,fastestLapSpeed,statusId`
- `races.csv`: `raceId,year,round,circuitId,name,date,time,url`
- `drivers.csv`: `driverId,driverRef,number,code,forename,surname,dob,nationality,url`
- Missing values = `\N` (fastestLapSpeed only from ~2004 on; position `\N` for DNF). drivers.csv may be **latin-1** (accented names) → `encoding ISO-8859-1` if names look broken.

## Task 1 · NiFi
```bash
mkdir -p ~/f1_in ~/f1_in/unzipped ~/scripts && cp ~/F1_data.zip ~/sample.json ~/f1_in/
cat > ~/scripts/unzip_f1.sh <<'EOF'
#!/bin/bash
unzip -o /home/vagrant/f1_in/F1_data.zip -d /home/vagrant/f1_in/unzipped
EOF
chmod +x ~/scripts/unzip_f1.sh
hdfs dfs -mkdir -p /user/vagrant/f1 /user/vagrant/f1_json && hdfs dfs -chmod 777 /user/vagrant/f1 /user/vagrant/f1_json
```
Flow (a) – zip:
```
ExecuteProcess(unzip_f1.sh, 60 s) → terminate
GetFile(~/f1_in/unzipped, Filter (results|races|drivers)\.csv, Recurse true) → PutHDFS(/user/vagrant/f1)
```
| Processor | Properties |
|---|---|
| ExecuteProcess | Command `/home/vagrant/scripts/unzip_f1.sh`, Run Schedule `60 sec`, Redirect Error Stream `true` |
| GetFile | Input `/home/vagrant/f1_in/unzipped`, File Filter `(results\|races\|drivers)\.csv`, **Recurse Subdirectories `true`** (zip may contain a folder), Keep Source `false`, Minimum File Age `5 sec` (unzip in progress) |
| PutHDFS | `/user/vagrant/f1`, Conflict `replace` |

Paste-ready File Filter (table above escapes `|`): `(results|races|drivers)\.csv`

Flow (b) – JSON:
```
GetFile(sample\.json) → ConvertRecord(JsonTreeReader → AvroRecordSetWriter) → UpdateAttribute(name) → PutHDFS(/user/vagrant/f1_json)
```
- UpdateAttribute `filename` = `${filename:substringBefore('.')}_avro_${now():format('yyyy-MM-dd')}.avro` ("odpowiedni typ i bieżąca data"). Also `mime.type` = `application/avro-binary`.

Check: `hdfs dfs -ls -R /user/vagrant/f1 /user/vagrant/f1_json; hdfs dfs -text /user/vagrant/f1_json/*.avro | head -2`.

## Task 2 · Spark: `spark/f1_spark.py`
```bash
spark-submit f1_spark.py /user/vagrant/f1 2>&1 | tee spark_log.txt
```

## Task 3 · HBase: `hbase/f1_hbase.py`
```bash
hdfs dfs -get -f /user/vagrant/f1/{results,races,drivers}.csv ~/f1_local/   # mkdir ~/f1_local first
~/venv/bin/python f1_hbase.py ~/f1_local 2>&1 | tee hbase_log.txt
```
Key `<year>#<raceId 4>#<positionOrder 2>` → a race's results contiguous and in finishing order. CF `r` result (points, position, laps, fastest lap speed/time), `d` driver (name, nationality, code), `e` event (race name, year, date).
Loads rows from a race in the year 2008 (has speed) and from 1990 (`\N` → cell not written = empty) → step 3 finds the empty cells, step 4 copies values from a complete row.
