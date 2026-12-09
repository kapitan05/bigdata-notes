# 2025 (Wrona, sheet 1) · Warsaw bus/tram locations (ZTM JSON)

Sheet: `previous_tasks/2025-2026/wrona-2025-2026-1.pdf` · data: `previous_tasks/Dane/locations.zip`

**NEW here (not in other solutions)**
- NiFi: **UnpackContent** (zip inside NiFi), **SplitJson → EvaluateJsonPath → RouteOnAttribute (regex `matches`)**, **AttributesToCSV + MergeContent with header**, **Funnel**, **Primary Node execution**, Batch Size.
- Spark: read **many CSVs with different names** (`trams_*`, `standard_*`…) → union; **bounding box** filter; **latest row per key** (`row_number` window); "active in **last 15 min**"; **tumbling windows** `F.window()`.
- HBase: **add a new column** to rows matching a condition (line = 1) + read **only updated rows** (`SingleColumnValueFilter` on the new column).

**Reused**: PutHDFS/parameter context (2026 sensors), single Parquet file `coalesce(1)` (sensors), HappyBase create-or-replace (sensors).

Data facts (checked):
- zip = 146 files `YYYYMMDDHHMMSS_bus.json` / `_tram.json` + `__MACOSX/` junk (filter it out!).
- File = `{"result":[{"Lines":"15","Lon":20.98,"VehicleNumber":"1276","Time":"2025-12-01 14:54:56","Lat":52.27,"Brigade":"8"}, ...]}`.
- **Sheet swaps lat/lon**: Warsaw is `lat 52.x`, `lon 21.x`. Correct filter: `51.5 ≤ lat ≤ 52.5 AND 20.5 < lon < 21.5`. Write this in README ("treść zamienia lat/lon").

## Task 1 · NiFi
```bash
mkdir -p ~/loc_in && cp ~/locations.zip ~/loc_in/          # scp'd before
hdfs dfs -mkdir -p /user/vagrant/locations && hdfs dfs -chmod 777 /user/vagrant/locations
```
Flow A (unzip):
```
GetFile ─▶ UnpackContent ─success▶ RouteOnAttribute(skip __MACOSX) ─json▶ PutFile(~/locations)
```
| Processor | Properties |
|---|---|
| GetFile | Input Directory `/home/vagrant/loc_in`, File Filter `.*\.zip`, Keep Source File `true` (re-runs every 60 s) or `false`, **Batch Size 5**; Scheduling: Run Schedule `60 sec`, **Execution `Primary node`** |
| UnpackContent | Packaging Format `zip`; auto-terminate `original`, `failure`→LogAttribute |
| RouteOnAttribute | `json` = `${filename:endsWith('.json'):and(${path:contains('MACOSX'):not()}):and(${filename:startsWith('._'):not()})}`; unmatched auto-terminate |
| PutFile | Directory `/home/vagrant/locations`, **Create Missing Directories `true`**, **Conflict Resolution `replace`** |

Flow B (JSON → 4 CSV → HDFS):
```
GetFile(~/locations, *.json, keep=false, Batch 5)
 → SplitJson($.result.*)
 → EvaluateJsonPath (Destination flowfile-attribute)
 → RouteOnAttribute ─trams/standard/express/unmatched─▶ AttributesToCSV → MergeContent → UpdateAttribute(name) ─▶ Funnel → PutHDFS
```
| Processor | Properties |
|---|---|
| GetFile | Input `/home/vagrant/locations`, File Filter `.*\.json`, Keep Source **false** ("usunięte"), Batch Size **5** |
| SplitJson | JsonPath Expression `$.result.*` |
| EvaluateJsonPath | Destination `flowfile-attribute`; `vehicle.id`=`$.VehicleNumber`, `vehicle.line`=`$.Lines`, `vehicle.brigade`=`$.Brigade`, `vehicle.lat`=`$.Lat`, `vehicle.lon`=`$.Lon`, `vehicle.time`=`$.Time` |
| RouteOnAttribute | Route to Property name; `trams`=`${vehicle.line:matches('^\S{1,2}$')}`, `standard`=`${vehicle.line:matches('^1\d{2}$')}`, `express`=`${vehicle.line:matches('^5\d{2}$')}`; `unmatched` = 4th branch |
| AttributesToCSV (×4, or 1 shared) | Attribute List `vehicle.id,vehicle.line,vehicle.brigade,vehicle.lat,vehicle.lon,vehicle.time`, Destination `flowfile-content`, Include Schema `false` |
| MergeContent (×4, one per branch!) | Merge Format Binary Concatenation, Min Entries `100`, Max Entries `5000`, Max Bin Age `30 sec`, Delimiter Strategy `Text`, Header `id,line,brigade,lat,lon,time` + **Shift+Enter**, Demarcator **Shift+Enter** |
| UpdateAttribute (×4) | `filename` = `trams_${now():format('yyyyMMdd_HHmmss_SSS')}.csv` (standard_/express_/unmatched_), `mime.type` = `text/csv` |
| Funnel | all 4 UpdateAttribute → Funnel → PutHDFS |
| PutHDFS | Directory `/user/vagrant/locations`, Conflict `replace` |

Why 4 MergeContents: one MergeContent would mix trams+buses in one file. Alternative: one MergeContent with **Correlation Attribute Name** = `route` set by an UpdateAttribute per branch (then name = `${route}_${now()...}.csv`).

Check:
```bash
hdfs dfs -ls /user/vagrant/locations
hdfs dfs -cat /user/vagrant/locations/trams_*.csv | head -5
ls ~/locations | wc -l     # 0 after flow B ran (deleted)
```

## Task 2 · Spark: `spark/locations_spark.py`
```bash
spark-submit locations_spark.py /user/vagrant/locations 2>&1 | tee spark_log.txt
```
"Last 15 min" = relative to **newest timestamp in data** (data is from 1.12.2025, `current_timestamp()` would give 0). Say so in README.

## Task 3 · HBase: `hbase/locations_hbase.py`
```bash
hdfs dfs -cat /user/vagrant/locations/trams_*.csv > ~/trams.csv
~/venv/bin/python locations_hbase.py ~/trams.csv 2>&1 | tee hbase_log.txt
```
Key `line#vehicle#time` (line first → "line 1" = prefix scan `1#`; careful: `1#` ≠ `10#` because of `#`). CF `v` (vehicle: id, line, brigade), `p` (position: lat, lon, time), `i` (info: depot – added later).
