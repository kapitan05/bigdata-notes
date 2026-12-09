# Solutions index – find the right template fast

Every folder = one past sheet, solved: `README.md` (NiFi steps + commands + traps) · `spark/*.py` · `hbase/*.py` (or `.java`/`.hb`, `hive/*.hql`).
Each README starts with **"NEW here"** = what only that solution shows. Everything is **untested on the VM** – first run there.

| Folder | Sheet | One-line identity |
|---|---|---|
| `prep_notes/` | 2026 (this year) | live generator, filter invalid values, QueryRecord new column, Avro+Parquet, rowkey design · **`VARIATIONS.md`** = 35 likely twists with snippets |
| `delivery_center/` | 2022·2023·2024 (5×) | HDFS→local export script, route by filename, ORC, month prefix scan, duplicate row |
| `2025_warsaw_locations/` | 2025 Wrona 1 | UnpackContent, SplitJson, EvaluateJsonPath, regex routing, Funnel, windows, latest per key |
| `2025_nextbike/` | 2025 Wrona 2 | InvokeHTTP REST, `length()`, ReplaceText CSV line, ≥50 rows, occupancy buckets, is_full |
| `2025_diabetes/` | 2025 LeON | MergeContent + correlation attr, small-files theory, headerless TSV, median/stddev, delete lowest |
| `2024_retake_wifi_nasa/` | Jan 2024 retake | **Hive HQL**, script creating HDFS dirs, JSON flattening, grid aggregation, key-range scan |
| `2022_f1/` | 2022 sheet 1 | unzip script every 60 s, 3-way join with name collisions, fill empty HBase cells |
| `2022_olist/` | 2022 sheet 3 | `ready_` prefix copy, exclude a file by regex, date filters, delete 2 oldest, duplicate orders |
| `2020_uk_accidents/` | 2020 | **Java HBase client**, `saveAsTable` (persistent SQL table), CSV→Avro+JSON, coded values |

## "The sheet asks for X" → copy from

### NiFi / HDFS
| X | Go to |
|---|---|
| copy local file → HDFS (GetFile → PutHDFS) | any; simplest `2020_uk_accidents` |
| CSV → Avro / JSON / Parquet (ConvertRecord) | `2020_uk_accidents` (Avro+JSON), `prep_notes` (Avro+Parquet) |
| JSON → Avro / Parquet / CSV | `delivery_center` (Avro+Parquet), `2022_olist` (CSV+Parquet), `2022_f1` (Avro), `2024_retake` (Avro inferred, CSV) |
| nested JSON → flat CSV (QueryRecord / RPATH) | `2024_retake_wifi_nasa`, `2022_olist` |
| add computed column / filter rows (QueryRecord SQL) | `prep_notes` |
| rename file: timestamp / date / type in name | `delivery_center`, `2022_f1`, `2022_olist`, `2025_warsaw_locations` (`_SSS`) |
| rename from epoch in filename | `prep_notes` |
| read cyclically / every 60 s, no-keep (delete source) | `prep_notes`, `delivery_center` |
| ignore temp files (`.tmp`, `__MACOSX`, `._*`) | `prep_notes`, `2025_warsaw_locations` |
| select files by name regex / exclude one file | `2022_f1` (include 3), `2022_olist` (negative lookahead) |
| route by filename to different dirs | `delivery_center` |
| run a shell script from NiFi (ExecuteProcess) | `2022_f1` (unzip), `2022_olist` (copy+prefix), `2024_retake` (hdfs mkdir/put), `delivery_center` (hdfs get) |
| HDFS → local filesystem | `delivery_center` |
| HDFS as NiFi source (ListHDFS→FetchHDFS) | `prep_notes` |
| unzip inside NiFi (UnpackContent), PutFile replace, create dir | `2025_warsaw_locations` |
| Primary Node, Batch Size, Run Schedule | `2025_warsaw_locations` |
| REST API (InvokeHTTP) + offline fallback | `2025_nextbike` |
| SplitJson + EvaluateJsonPath → attributes | `2025_warsaw_locations`, `2025_nextbike` |
| JsonPath list size `length()` | `2025_nextbike` |
| RouteOnAttribute with regex `matches` | `2025_warsaw_locations` |
| attributes → CSV line (AttributesToCSV / ReplaceText) | `2025_warsaw_locations` / `2025_nextbike` |
| merge many small → big (MergeContent, header, min entries, correlation attr) | `2025_diabetes`, `2025_nextbike`, `2025_warsaw_locations` |
| add source filename as column | `2025_diabetes` (ReplaceText line-by-line) |
| Funnel | `2025_warsaw_locations` |
| parameter context, schema text | `prep_notes` |
| "explain why no small files in HDFS" | `2025_diabetes` (paste-ready answer), `../10_theory.md` |

### Spark
| X | Go to |
|---|---|
| read many CSVs + `input_file_name` / file count | `prep_notes`, `2025_diabetes` |
| union files of different kinds | `2025_warsaw_locations` |
| headerless / tab / `;` separated | `2025_diabetes` (text+split), `2025_nextbike` (`sep ;`) |
| encoding, `\N` nulls, quoted commas | `delivery_center` (ISO-8859-1), `2022_f1` (`nullValue`), `2024_retake` (`escape`) |
| cast + drop invalid / impossible values | `prep_notes`, `2025_diabetes` (`try_cast`) |
| dedup | `prep_notes` (event_id), `delivery_center`, `2022_olist` |
| join 2–3 tables, column collisions, broadcast | `2022_f1`, `delivery_center`, `2022_olist` |
| timestamp parsing (AM/PM, dd/MM, ISO, bad dates) | `delivery_center`, `2020_uk_accidents`, `2025_nextbike`, `2025_diabetes` (CORRECTED policy) |
| date range / last month / first half-year | `delivery_center`, `2022_olist` |
| bounding box filter | `2025_warsaw_locations` |
| max/avg with conditions | `prep_notes`, `delivery_center`, `2022_f1`, `2022_olist` |
| groupBy + several aggs | all |
| mean/median/min/max/stddev | `2025_diabetes` |
| pre vs post (conditional avg, pivot-like) | `2025_diabetes` |
| latest record per key (window row_number) | `2025_warsaw_locations`, `2025_nextbike` |
| time windows (15 min), "last 15 min" | `2025_warsaw_locations` |
| buckets / ranges, derived %, boolean flag | `2025_nextbike` |
| code → label map | `2020_uk_accidents` |
| 2-D grid on rounded coords | `2024_retake_wifi_nasa` (Spark + Hive) |
| write Parquet (1 file) / ORC / CSV | `prep_notes` / `delivery_center` / `2024_retake`, `2020_uk_accidents` |
| temp view + SQL on view | all; `2022_f1`, `2022_olist` (aggregate the view) |
| persistent table `saveAsTable` | `2020_uk_accidents` |
| Hive HQL script + beeline log | `2024_retake_wifi_nasa`, `../05_hive_cheatsheet.md` |

### HBase
| X | Go to |
|---|---|
| create-or-replace, families, batch put | all `*_hbase.py` |
| Java client instead of Python | `2020_uk_accidents/hbase/VehiclesHBase.java` |
| HBase shell script only (no Python) | `prep_notes/hbase/hbase_job.hb` |
| row-key design explanation | `prep_notes`, `delivery_center` |
| prefix scan (one sensor / month / line / order) | `prep_notes`, `delivery_center`, `2025_warsaw_locations`, `2022_olist` |
| key range scan (`row_start`/`row_stop`) | `2024_retake_wifi_nasa` |
| first N rows (`limit`) | `2020_uk_accidents` |
| value filter `<` / `=` on numbers (zero-pad) | `prep_notes` |
| range filter on a column (year 1989–1990, AND) | `2025_diabetes` |
| compare 2 columns in one row (client side) | `2025_nextbike` |
| add a new column to matching rows + read only those | `2025_warsaw_locations`, `2025_nextbike` |
| update 1–2 columns | `2024_retake_wifi_nasa`, `2020_uk_accidents` (versions shown) |
| find empty cells + fill from other row | `2022_f1` |
| delete N lowest / oldest | `2025_diabetes`, `2022_olist` |
| new row from existing row / duplicate with today's date | `prep_notes`, `delivery_center` |
| read only duplicates / only updated rows | `2022_olist` / `2022_f1`, `2025_*` |
