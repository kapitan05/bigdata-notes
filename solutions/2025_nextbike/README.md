# 2025 (Wrona, sheet 2) · Barcelona bike stations (REST / GBFS JSON)

Sheet: `previous_tasks/2025-2026/wrona-2025-2026-2.pdf` · data: `previous_tasks/Dane/next_bike.zip` (`responses/*.json` + ready `nextbike.csv`)

**NEW here (not in other solutions)**
- NiFi: **InvokeHTTP** (REST GET every 60 s) with **GetFile fallback**; JsonPath **`length()`**; build CSV line with **ReplaceText (Always Replace)**; MergeContent **≥ 50 entries** + header; export file named `IMIE_NAZWISKO_NUMERINDEKSU.xml`.
- Spark: **`;` separator**, boolean column filter, derived metrics (free docks, **occupancy %**, **is_full** flag), **bucketing into ranges** with `when` chain.
- HBase: **compare two columns of the same row** (bikes > docks) – not possible with a single HBase filter → read + compare in client → put new column `is_full`.

**Reused**: latest/sort/parquet 1 file (warsaw_locations), PutHDFS, HappyBase create-or-replace.

Data facts (checked):
- `responses/*.json`: `{"last_updated":..,"data":{"stations":[{"station_id","num_vehicles_available","vehicle_types_available":[{..},{..}],"num_docks_available","is_installed","is_renting","is_returning","last_reported"}]}}`.
- `nextbike.csv`: 34 880 rows, `;` separated, header `station_id;num_vehicles_available;num_docks_available;num_vehicle_types_available;is_installed;is_renting;is_returning;last_reported`; `is_renting` is **always True** (filter still required, count before/after) ; `last_reported` = ISO with micros + `+00:00`.
- Many snapshots of the same station (one per minute) → for "per station" questions take the latest snapshot.

## Task 1 · NiFi
```bash
mkdir -p ~/bike && cd ~/bike && unzip -o ~/next_bike.zip -x '__MACOSX/*'    # fallback data
hdfs dfs -mkdir -p /user/vagrant/nextbike && hdfs dfs -chmod 777 /user/vagrant/nextbike
curl -s -o /dev/null -w '%{http_code}\n' https://api.citybik.es/gbfs/3/bicing/station_status.json   # offline -> 000
```
```
InvokeHTTP (or GetFile fallback) → SplitJson → EvaluateJsonPath → ReplaceText → MergeContent → UpdateAttribute → PutHDFS
```
| Processor | Properties |
|---|---|
| InvokeHTTP | HTTP Method `GET`, HTTP URL `https://api.citybik.es/gbfs/3/bicing/station_status.json`, Run Schedule `60 sec`; use relationship **`Response`**; auto-terminate Original/Retry/No Retry/Failure (or log) |
| *GetFile (fallback)* | Input `/home/vagrant/bike/responses`, Filter `.*\.json`, Keep Source `true`, Run Schedule `60 sec`, Batch Size `1` |
| SplitJson | JsonPath `$.data.stations.*` |
| EvaluateJsonPath | Destination `flowfile-attribute`, Return Type `scalar`: `station.id`=`$.station_id`, `station.num_vehicles_available`=`$.num_vehicles_available`, `station.num_docks_available`=`$.num_docks_available`, `station.last_reported`=`$.last_reported`, **`vehicle.num_vehicle_types_available`=`$.vehicle_types_available.length()`** |
| ReplaceText | Replacement Strategy `Always Replace`, Evaluation Mode `Entire text`, Replacement Value `${station.id};${station.num_vehicles_available};${station.num_docks_available};${vehicle.num_vehicle_types_available};${station.last_reported}` |
| MergeContent | Binary Concatenation, **Minimum Number of Entries `50`**, Max Entries `1000`, Max Bin Age `60 sec`, Delimiter Strategy `Text`, Header `id;num_vehicles_available;num_docks_available;num_vehicle_types_available;last_reported_date`+Shift+Enter, Demarcator Shift+Enter |
| UpdateAttribute | `filename` = `${now():format('yyyyMMdd_HHmm_ss_SSS')}_nextbike.csv` |
| PutHDFS | `/user/vagrant/nextbike`, Conflict `replace` |

If `length()` returns nothing: alternative `$.vehicle_types_available` into attr `vt` then `${vt:jsonPath('$.length()')}` in UpdateAttribute.
Date-only column variant: `${station.last_reported:substringBefore('T')}`.

Check: `hdfs dfs -ls /user/vagrant/nextbike; hdfs dfs -cat /user/vagrant/nextbike/*_nextbike.csv | head -5; hdfs dfs -cat '/user/vagrant/nextbike/*.csv' | wc -l`.
Export: right-click canvas → Create template → Templates menu → download → rename `IMIE_NAZWISKO_NUMERINDEKSU.xml`.

## Task 2 · Spark: `spark/nextbike_spark.py`
```bash
hdfs dfs -put -f ~/bike/nextbike.csv /user/vagrant/nextbike_src/
spark-submit nextbike_spark.py /user/vagrant/nextbike_src 2>&1 | tee spark_log.txt
```
Occupancy = bikes / (bikes + free docks) · 100. Free docks = `num_docks_available` (that column already means free places).

## Task 3 · HBase: `hbase/nextbike_hbase.py`
```bash
~/venv/bin/python nextbike_hbase.py ~/bike/nextbike.csv 2>&1 | tee hbase_log.txt
```
Key `station_id#last_reported` (one station = prefix scan). CF `s` (station: id, is_installed, is_renting, is_returning), `a` (availability: bikes, docks, types, last_reported), later `s:is_full`.
