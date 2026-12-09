# 02 · NiFi 1.28 cheat sheet (course VM: http://vlNN:9443/nifi, no login)

## UI basics (lab 4)
- Add a processor: drag the ⚙ icon onto the canvas and type its name. Right-click → **Configure** has the tabs Settings / Scheduling / Properties / Relationships.
- **Relationships tab**: tick *terminate* for every relationship that is not connected. A processor with a ⚠ is invalid: hover over it to see why.
- A connection is created by dragging from processor A to B and choosing the relationship. One relationship may go to **several** targets, and each gets a copy.
- Controller services (readers and writers): click → next to the field → the service is created → click the 🔧/→ arrow → configure → ⚡ **Enable**.
- Right-click → **Run Once** to test one step. On a queue: right-click → **List queue** → 👁 to see the content. **Empty queue** discards data.
- Right-click a processor → **View data provenance** (what happened, content before and after).
- Start everything: click on an empty canvas area → ▶ in the Operate palette. Stop with ■.
- Parameters: ☰ → Parameter Contexts. Use them as `#{name}`, and bind them to the process group via Configure → General.
- **Export**:
  - Template XML: select all → Operate palette → *Create template* → ☰ → Templates → ⬇.
  - Flow definition JSON: right-click the process group → *Download flow definition*.
- **Import**:
  - Template: Operate → *Upload template*, then drag the template icon onto the canvas.
  - Flow definition JSON: drag a Process Group and use the upload icon next to its name.
  - Imported services arrive disabled, so enable them.

## Processors: key properties
| Processor | Must-set properties | Notes |
|---|---|---|
| **GetFile** | Input Directory, File Filter (regex, `.*\.csv`), Keep Source File (`false` = move), Batch Size, Minimum File Age, Polling Interval | "bez pozostawienia" = Keep Source false |
| ListFile → FetchFile | Input Directory / File to Fetch `${absolute.path}/${filename}`, Completion Strategy (None/Move/Delete) | keeps state, does not delete |
| **PutFile** | Directory, Conflict Resolution (`replace`), Create Missing Directories `true` | |
| **PutHDFS** | Hadoop Configuration Resources = `/usr/local/hadoop/etc/hadoop/core-site.xml,/usr/local/hadoop/etc/hadoop/hdfs-site.xml`, Directory, Conflict Resolution `replace` | Permission denied → `hdfs dfs -chmod -R 777 dir` |
| GetHDFS | Directory, Keep Source File (**default false = deletes in HDFS!**) | prefer ListHDFS + FetchHDFS |
| **ListHDFS** → **FetchHDFS** | Directory, File Filter, **File Filter Mode `Files Only`** (default mode filters the dir name too → 0 files!); Fetch: `${path}/${filename}` | |
| **UpdateAttribute** | dynamic props: `filename` = expression | renaming, mime.type, custom attributes |
| **RouteOnAttribute** | Routing Strategy *Route to Property name*; prop = boolean EL | each prop becomes a relationship, plus `unmatched` |
| **ConvertRecord** | Record Reader + Record Writer | CSV↔JSON↔Avro↔Parquet |
| **QueryRecord** | Reader, Writer, dynamic prop = SQL `SELECT ... FROM FLOWFILE` | adds columns / filters rows; prop name = relationship |
| UpdateRecord | Replacement Value Strategy *Literal* or *Record Path*; prop `/newcol` = `${...}` or `concat(/a,'_')` | add/overwrite a field |
| **SplitJson** | JsonPath Expression `$.result.*` / `$.data.stations.*` | 1 FlowFile per element |
| **EvaluateJsonPath** | Destination `flowfile-attribute`; props `vehicle.id` = `$.VehicleNumber` | extract into attributes |
| AttributesToCSV | Attribute List `a,b,c`, Destination `flowfile-content`, Include Schema (header) | attributes → CSV line |
| AttributesToJSON | Attributes List, Destination | |
| **ReplaceText** | Replacement Strategy (Prepend / Regex Replace / Always Replace), Evaluation Mode Entire text | add a header; build a line `${a};${b}` |
| **MergeContent** | Merge Strategy *Bin-Packing*, Merge Format *Binary Concatenation*, Min/Max Entries, Max Bin Age, Correlation Attribute Name, Header/Delimiter `Text` | many small → 1 big; **Delimiter = Shift+Enter** (newline) |
| MergeRecord | Reader/Writer, Min/Max Records | record-aware merge (one header) |
| **UnpackContent** | Packaging Format `zip` | outputs the files inside the archive |
| CompressContent | Mode compress/decompress, Format gzip/… | |
| **InvokeHTTP** | HTTP Method GET, HTTP URL, Run Schedule `60 sec` | response in `Response` |
| **ExecuteProcess** | Command (full path!), Command Arguments, Run Schedule | runs a script on a timer, no input |
| ExecuteStreamCommand | Command Path, Command Arguments (`;`-separated) | runs per FlowFile, content goes to stdin |
| GenerateFlowFile | Custom Text, Run Schedule | test data |
| LogAttribute / LogMessage | | debug, dead-letter |
| SplitText / SplitRecord | Line Split Count, Header Line Count `1` | |
| Funnel | – | merges many connections into 1 queue |

## Record services
| Service | Settings |
|---|---|
| CSVReader | Schema Access *Infer Schema* or *Use 'Schema Text'*; Treat First Line as Header `true`; Value Separator `,` / `;` |
| CSVRecordSetWriter | Schema Write Strategy, Include Header Line `true`, Value Separator |
| JsonTreeReader | Infer Schema (handles an array or one object per line) |
| JsonRecordSetWriter | Output Grouping *Array* / *One Line Per Object* |
| AvroReader | Use Embedded Avro Schema |
| AvroRecordSetWriter | Embed Avro Schema (default) |
| ParquetReader / ParquetRecordSetWriter | defaults |

Avro schema text template:
```json
{"type":"record","name":"r","fields":[{"name":"id","type":["null","string"]},{"name":"x","type":["null","double"]},{"name":"n","type":["null","int"]}]}
```

## Expression Language (EL)
```
${filename}  ${absolute.path}  ${path}  ${fileSize}  ${uuid}  ${mime.type}
${now():format('yyyyMMdd_HHmmss_SSS')}           # timestamp in name
${filename:substringBefore('.')}  ${filename:substringBeforeLast('.')}  ${filename:substringAfterLast('_')}
${filename:replace('.json','.csv')}   ${filename:replaceAll('[0-9]+','X')}
${filename:equals('orders.csv')}  ${filename:startsWith('ready_')}  ${filename:endsWith('.csv')}
${vehicle.line:matches('^\S{1,2}$')}            # regex full match -> boolean
${a:isEmpty():not()}  ${a:gt(10)}  ${a:toNumber():multiply(1000):format('yyyy-MM-dd')}
${a:length()}    ${literal('x')}    ${a:append('_x')}  ${a:prepend('ready_')}
list size: in EvaluateJsonPath use JsonPath  n = $.vehicle_types_available.length()
${'attr with.dots'}  ${allAttributes('a','b'):isEmpty()}
```
Date pattern = Java SimpleDateFormat: `yyyy MM dd HH mm ss SSS`.

## QueryRecord SQL (Apache Calcite)
```sql
SELECT *, CAST(ROUND(temperature * 1.8 + 32, 1) AS DOUBLE) AS temperature_f FROM FLOWFILE   -- 9/5 = 1 (integer division!)
SELECT * FROM FLOWFILE WHERE pm25 > 50 AND district = 'Wola'
SELECT "timestamp", "Lines" FROM FLOWFILE      -- quote reserved words / CamelCase names
RPATH_STRING("user", '/name')                  -- nested field
```

## Recipes from past sheets
**1. File → HDFS (2020, all years)**: `GetFile → PutHDFS`.
**2. CSV → Avro + JSON / Parquet**: `GetFile → ConvertRecord(CSVReader→AvroRecordSetWriter) → UpdateAttribute(filename .avro) → PutHDFS`, and the same with JsonRecordSetWriter or ParquetRecordSetWriter. "Independent conversion" = two ConvertRecords fed from one GetFile.
**3. Unzip on a timer (2022 F1, 2025 locations)**:
```
GetFile(*.zip, Keep Source true, Run Schedule 60 sec, Batch Size 5, Execution: Primary node)
  → UnpackContent(zip) → PutFile(~/locations, Create Missing Dirs true, Conflict replace)
```
Alternative: ExecuteProcess `unzip -o /home/vagrant/in/F1.zip -d /home/vagrant/in/f1`. `Primary Node` = Scheduling tab → Execution.
**4. Choose files by name**: GetFile File Filter `(results|races|drivers)\.csv`, or RouteOnAttribute `${filename:equals('orders.csv')}`.
**5. Timestamp in name**: UpdateAttribute `filename` = `${filename:substringBefore('.')}_${now():format('yyyyMMddHHmmss')}.csv`.
**6. Prefix copy every 60 s (2022 Olist)**: ExecuteProcess on `bash -c "for f in /home/vagrant/src/*.csv; do cp $f /home/vagrant/in/ready_$(basename $f); done"`. Then GetFile Filter `ready_(?!olist_orders_dataset).*\.csv` (negative lookahead) or a RouteOnAttribute exclusion.
**7. JSON array → split → attributes → route → CSV (2025 Warsaw locations)**:
```
GetFile(*.json, keep=false, Batch 5) → SplitJson($.result.*) → EvaluateJsonPath(flowfile-attribute:
   vehicle.id=$.VehicleNumber, vehicle.line=$.Lines, vehicle.brigade=$.Brigade,
   vehicle.lat=$.Lat, vehicle.lon=$.Lon, vehicle.time=$.Time)
 → RouteOnAttribute: trams=${vehicle.line:matches('^\S{1,2}$')}  standard=${vehicle.line:matches('^1\d{2}$')}
                     express=${vehicle.line:matches('^5\d{2}$')}  (+ unmatched)
 → (per branch) AttributesToCSV(Attribute List vehicle.id,vehicle.line,...; Destination flowfile-content;
                                Include Schema false)
 → MergeContent(Min Entries 50, Max Bin Age 30 s, Delimiter Strategy Text,
                Header = "id,line,brigade,lat,lon,time"+Shift+Enter, Demarcator = Shift+Enter)
 → UpdateAttribute(filename=trams_${now():format('yyyyMMdd_HHmmss_SSS')}.csv, mime.type=text/csv)
 → Funnel → PutHDFS
```
**8. REST every 60 s (2025 bike stations)**: `InvokeHTTP(GET url, Run Schedule 60 sec)` → `SplitJson($.data.stations.*)` → `EvaluateJsonPath(station.id=$.station_id, …, vehicle.num_vehicle_types_available=$.vehicle_types_available.length())` → `ReplaceText` (Always Replace: `${station.id};${station.num_vehicles_available};…`) → `MergeContent(Min Entries 50, Header = CSV header, Delimiter newline)` → `UpdateAttribute(filename=${now():format('yyyyMMdd_HHmm_ss_SSS')}_nextbike.csv)` → PutHDFS. Offline fallback: GetFile on the unzipped `responses/*.json`.
**9. Many small files → big (2025 Diabetes)**: GetFile → UpdateAttribute(`dataset.name`=`diabetes`) → ReplaceText (Regex Replace, Line-by-Line, `^(.*)$` → `$1\t${filename}`; adds a source-file column) → MergeContent(Binary Concatenation, Correlation Attribute Name `dataset.name`, Min Entries 10, Max Bin Age 30 s) → UpdateAttribute(filename `diabetes_${now():format('yyyyMMddHHmmss')}.txt`) → PutHDFS(`/user/vagrant/data/diabetes/raw`).
**10. Script that pulls HDFS → local**: ExecuteProcess `/home/vagrant/scripts/export_reference.sh` (see 01_hdfs).
**11. Dead-letter**: every `failure` → UpdateAttribute(`error.source`=name) → PutFile(`/home/vagrant/nifi_errors`).

## Troubleshooting (lab 4)
- ListHDFS runs but Out 0, no state, no error → File Filter Mode = `Files Only`; Hadoop Configuration Resources set.
- Avro field shows as bytes → SQL ROUND gives DECIMAL → `CAST(... AS DOUBLE)`.
```bash
tail -f $NIFI_HOME/logs/nifi-app.log          # errors / stack traces
curl -s localhost:9443/nifi-api/flow/about    # version
```
- Invalid processor: an unconnected relationship (terminate it) or a disabled service.
- Nothing moves: is the processor started? Is the back pressure full (red queue)? Is the file younger than Minimum File Age?
- HDFS Permission denied: NiFi writes as its OS user, so run `hdfs dfs -chmod -R 777 /user/vagrant/dir`.
- Connection refused: HDFS is down → `sudo bigdata-start`, `jps`.
