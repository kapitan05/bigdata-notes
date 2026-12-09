# 06 · NiFi processor mapping: sheet phrase → processor → property → why

## 0. Relationships (why "terminate original")
- Every processor emits FlowFiles on named **relationships** (`success`, `failure`, `original`, `matched`, …).
- Each relationship must be either **connected** to a next processor or **auto-terminated** (= FlowFile dropped, end of path). Otherwise the processor is **invalid ⚠** and won't start.
- `original` exists on processors that create *new* content from an input (QueryRecord, SplitJson, UnpackContent, MergeContent, InvokeHTTP, AttributesToCSV…). It carries the **unchanged input**. We already have the result (`with_temp`, `split`, `merged`…), so the input copy is not needed → terminate. Keep it only if you want to also save/route the original.
- `success` of the **last** processor (PutHDFS) → terminate: nothing follows.
- `failure` → connect to an errors PutFile (debuggable, nice in screenshot) or terminate. Never leave failures unseen in the exam if you can – a red/growing errors queue tells you what is wrong.
- `retry` (1.28 checkbox on Relationships tab): re-try instead of route; not needed in the exam.

## 1. 2026 sensors: every choice ↔ criterion
| Criterion | Processor / property | Why this, not other |
|---|---|---|
| K1-1 start generator, HDFS dirs | console: `./sensor_generator &`, `hdfs dfs -mkdir -p …/{raw,avro,parquet}`, `chmod 777` | dirs must exist + NiFi writes as its own user → 777 avoids Permission denied |
| K1-2 "cykliczne wczytywanie" | GetFile **Run Schedule 10 sec** | cyclic = timer-driven schedule; generator makes a file every 5 s |
| K1-2 "bez pozostawiania źródła" | GetFile **Keep Source File = false** | deletes file after read. ListFile+FetchFile keeps files → wrong here |
| K1-3 "filtrowanie plików" | GetFile **File Filter `measurements_.*\.csv`**, **Minimum File Age 2 s**, Ignore Hidden true | generator writes `.tmp` then renames + has `.generator.lock` → only finished CSV; age = never half-written. Content filter (if sheet means rows) = QueryRecord `WHERE` / RouteOnAttribute `${fileSize:gt(100)}` |
| K1-4 "zastąpienie stempla czasowego" | UpdateAttribute **`filename`** = epoch from name → `format('yyyyMMdd_HHmmss')` | name is an *attribute*, so UpdateAttribute (not content). Replacing the epoch in the name = "replace timestamp". `${now()}` variant = time of ingestion |
| K1-5 "zapis w katalogu raw" | PutHDFS Directory `#{hdfs.base}/raw`, Conflict `replace`, Hadoop conf files | PutHDFS needs core-site+hdfs-site to find NameNode; replace = re-runs don't fail |
| K1-6 "kolumna z poprawnie obliczoną temperaturą" (2 pkt) | **QueryRecord** SQL `CASE WHEN temperature BETWEEN -40 AND 60 THEN CAST(ROUND(temperature*1.8+32,1) AS DOUBLE) END` | QueryRecord adds a computed column in one step (UpdateRecord can't do CASE easily). "poprawnie": `1.8` not `9/5` (int division = 1), `999` sentinel → NULL |
| K1-6 schema | CSVReader **Schema Text** (temperature double) | inferred schema may make numbers strings if a cell is empty → math fails. Explicit types = correct arithmetic |
| K1-6 "konwersja do AVRO i Parquet" | QueryRecord writer = **AvroRecordSetWriter**; ConvertRecord **AvroReader → ParquetRecordSetWriter** | one SQL result, two formats; Avro has embedded schema → Parquet conversion lossless |
| K1-6 "aktualizacja nazw i zapis" | UpdateAttribute `filename` `.avro` / `.parquet`; PutHDFS `avro`, `parquet` | content changed format → extension must match; separate dirs = clear validation |
| Flow 2 source | **ListHDFS → FetchHDFS** on `raw` | Flow 2 must start from data in HDFS (raw layer). ListHDFS keeps state → each file once, nothing deleted (GetHDFS would delete raw!). Filter `measurements_.*\.csv` skips PutHDFS temp dot-files; **File Filter Mode `Files Only`** (default lists 0 – verified) |
| K1-7 complete scenario | everything started, generator resumed, queues moving | screenshot of green canvas + counters |
| K1-8 HDFS check + data correctness | `hdfs dfs -ls -R`, `-cat raw`, `-text avro` (temperature_f visible, null for 999) | proves both "content" and "correct value" |
| K1-9 export, commands, screenshots | template XML / flow definition JSON, `history`, PNGs | deliverables |

## 2. Processor catalogue (when the sheet says … → use)
| Processor | Use when sheet says | Key properties → why | Sheets |
|---|---|---|---|
| **GetFile** | "wczytanie plików z katalogu", "cyklicznie", "bez pozostawienia" | Input Directory; **File Filter** regex = which files; **Keep Source File** false=move/true=copy; **Batch Size** = max files per run ("maks. 5 w batchu"); Min File Age = skip files being written; Run Schedule = cycle | all |
| ListFile → FetchFile | "nie usuwać plików", only new files, cluster | ListFile keeps state; FetchFile Completion Strategy None/Move/Delete | – |
| **PutFile** | write to local dir ("rozpakować do ~/locations", export, errors) | Directory; **Create Missing Directories** true ("jeśli nie istnieje – utworzyć"); **Conflict Resolution** replace ("polityka replace") | 2025 Wrona1, errors |
| **PutHDFS** | "zapis do HDFS / katalogu X" | Hadoop Configuration Resources (core-site,hdfs-site); Directory; Conflict replace | all |
| **ListHDFS → FetchHDFS** | read from HDFS (2nd flow, "pobranie z HDFS") | Directory, File Filter (skip `.` temp files); Fetch `${path}/${filename}` | 2026, DeliveryCenter (export alt.) |
| GetHDFS | – avoid | Keep Source File default **false → deletes in HDFS** | – |
| **UpdateAttribute** | rename, "stempel czasowy / data / typ w nazwie", add attribute ("dataset.name") | dynamic prop `filename` = EL; any custom attr | all |
| **RouteOnAttribute** | "rozdziel strumień", "pominąć plik", orders vs reference | Routing Strategy *Route to Property name*; each prop = boolean EL = new relationship; `unmatched` = rest | Wrona1 (regex), DeliveryCenter, Olist |
| **ConvertRecord** | "konwersja CSV/JSON → AVRO/JSON/Parquet/CSV" | Reader (format in) + Writer (format out); Infer Schema = "automatyczna detekcja schematu" | 2020, 2022, 2024, 2026 |
| **QueryRecord** | "dodać kolumnę obliczoną", "filtrować rekordy", "spłaszczyć JSON" | SQL per dynamic prop (prop name = relationship); quote reserved words; `1.8` not `9/5` | 2026, 2024 NASA |
| UpdateRecord | set/overwrite one field with constant/EL | Replacement Value Strategy; `/field` = value | alt. |
| **SplitJson** | "wyekstrahować elementy z tablicy JSON" | JsonPath `$.result.*` / `$.data.stations.*` → 1 FlowFile per element | Wrona1, Wrona2 |
| **EvaluateJsonPath** | "zmapować pola na atrybuty" (`VehicleNumber → vehicle.id`) | Destination **flowfile-attribute**; prop name = attribute, value = JsonPath; `.length()` = list size | Wrona1, Wrona2 |
| AttributesToCSV | attributes → CSV line | Attribute List (order = columns); Destination flowfile-content; Include Schema = header | Wrona1 |
| **ReplaceText** | build line from attributes; add column to each line; prepend header | Always Replace `${a};${b}`; Regex Replace Line-by-Line `^(.+)$`→`$1;${filename}` | Wrona2, Diabetes |
| **MergeContent** | "połączyć małe pliki", "plik ≥ 50 wpisów", one CSV from many lines | Binary Concatenation; **Min Number of Entries** (≥50); Max Bin Age (flush); **Correlation Attribute Name** (group by attr); Header/Demarcator (newline = Shift+Enter) | Diabetes, Wrona1/2 |
| **UnpackContent** | "rozpakować zip w NiFi" | Packaging Format zip; outputs each file inside | Wrona1 |
| **ExecuteProcess** | "wykonanie skryptu" (unzip, copy with prefix, hdfs mkdir/put, hdfs get) | Command = **full path** of script; Run Schedule 60 s; Redirect Error Stream | F1, Olist, 2024, DeliveryCenter |
| **InvokeHTTP** | "wywołać REST API (GET) co 60 s" | HTTP Method GET, URL, Run Schedule 60 sec; use `Response` | Wrona2 |
| Funnel | "przekaż pliki do Funnel" | merges several connections into one queue before one PutHDFS | Wrona1 |
| LogAttribute | debug / dead-letter | – | – |

## 3. Scheduling tab (when asked)
| Sheet phrase | Setting |
|---|---|
| "co 60 sekund", "cyklicznie" | Run Schedule `60 sec` (Timer driven) |
| "uruchamiany na Primary Node" | Execution `Primary node` |
| "maks. N plików w batchu" | GetFile Batch Size `N` (property, not scheduling) |
| run once (scripts, mkdir) | Run Schedule `1 day`, or right-click → Run Once |

## 4. Record services (Controller Services, enable ⚡)
| Need | Reader / Writer | Why |
|---|---|---|
| CSV in | CSVReader: Infer Schema (fast) or **Schema Text** (correct types for math) | header true; separator `,`/`;` |
| JSON in | JsonTreeReader (array or one object per line) | Infer Schema |
| Avro in | AvroReader (embedded schema) | after an Avro step |
| out | AvroRecordSetWriter / ParquetRecordSetWriter / CSVRecordSetWriter (header) / JsonRecordSetWriter | format asked |
