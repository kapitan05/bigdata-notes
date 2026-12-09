# 2026-27 · Reconstructed task sheet (likely wording) ↔ criteria K ↔ our implementation

**Not the real sheet.** Written from the real grading criteria (`previous_tasks/2026-2027/task.docx`) in the style of the 2022–2025 sheets ("dokładne polecenie podobne do tych z zeszłych lat"). Bold = values the tutor will fix (district, threshold…) → change constants, not code.

---
## Zadanie 1: Składowanie danych w HDFS przy pomocy Apache NiFi (12 pkt.)
| # | Likely wording (PL) | Meaning | K | Our implementation |
|---|---|---|---|---|
| 1 | Uruchomić aplikację `sensor_generator` w tle i sprawdzić jej status. Utworzyć w HDFS katalogi `raw`, `avro`, `parquet` w `/user/<user>/sensors`. | start generator, HDFS dirs | K1-1 | RUNBOOK §1: `nohup ./sensor_generator &`, `status`, `hdfs dfs -mkdir -p …/{raw,avro,parquet}` |
| 2a | Przygotować przepływ (Flow 1), który **cyklicznie (co 10 s)** wczytuje pliki CSV z katalogu generatora **bez pozostawiania plików źródłowych**. | read every N s, delete source | K1-2 | GetFile: Run Schedule `10 sec`, Keep Source File `false` |
| 2b | Wczytywać **wyłącznie kompletne pliki pomiarowe** (`measurements_*.csv`), pomijając pliki tymczasowe. | filter files | K1-3 | GetFile File Filter `measurements_.*\.csv`, Min File Age `2 sec` |
| 2c | **Zastąpić stempel czasowy w nazwie pliku** czytelną datą w formacie `yyyyMMdd_HHmmss`. | rename | K1-4 | UpdateAttribute `filename` = epoch → `format('yyyyMMdd_HHmmss')` |
| 2d | Zapisać pliki w katalogu **raw** w HDFS. | write raw | K1-5 | PutHDFS `#{hdfs.base}/raw`, Conflict replace |
| 3a | Przygotować drugi przepływ (Flow 2), który odczytuje pliki z katalogu raw i **dodaje kolumnę z temperaturą w stopniach Fahrenheita** (`temperature_f`). | computed column (2 pkt) | K1-6 | ListHDFS(Files Only)→FetchHDFS→QueryRecord `CASE … CAST(ROUND(t*1.8+32,1) AS DOUBLE)`; `999` → NULL |
| 3b | Przekonwertować dane do formatów **AVRO i Parquet**. | 2 formats | K1-6 | QueryRecord writer Avro; ConvertRecord Avro→Parquet |
| 3c | Zaktualizować nazwy plików (rozszerzenie zgodne z formatem) i zapisać do katalogów `avro` i `parquet` w HDFS. | rename + write | K1-6 | UpdateAttribute `.avro`/`.parquet`; 2× PutHDFS |
| 4 | Wykonać kompletny scenariusz ładowania danych. | run all | K1-7 | all ▶ + generator resume; canvas screenshot |
| 5 | Sprawdzić zawartość katalogów HDFS oraz poprawność danych (np. wartości temperatury). | verify | K1-8 | `hdfs dfs -count`, `-cat raw`, `-text avro` (`temperature_f` double, null for 999) |
| – | **Elementy rozwiązania:** lista poleceń konsolowych, plik XML/JSON z przepływem NiFi, zrzuty ekranu (przepływ, HDFS, zawartość pliku). | deliverables | K1-9 | `history > commands.txt`, template + flow definition, PNGs |

Possible twists → where to look: Kelvin/°C→°F variant (README Task 1), filter rows e.g. `pm25 > X` (`WHERE` in QueryRecord), merge small files before HDFS (`2025_diabetes` MergeContent), date in dir name (`#{hdfs.base}/raw/${now():format('yyyyMMdd')}`), CSV→JSON (`2020_uk_accidents`).

---
## Zadanie 2: Transformacja i analiza danych w Spark (12 pkt.)
| # | Likely wording (PL) | K | Our implementation (`spark/sensors_spark.py`) |
|---|---|---|---|
| 1 | Wczytać **wszystkie pliki CSV** z katalogu raw w HDFS do jednego DataFrame. | K2-1 | `read.csv(raw/*.csv)` + `input_file_name()`, prints file count |
| 2 | Sprawdzić schemat, **przekonwertować typy** (timestamp, liczby) i policzyć rekordy. | K2-2 | `printSchema()` before/after casts, `count()` |
| 3 | Usunąć **duplikaty**, odfiltrować **niepoprawne rekordy** (wartości spoza zakresu, puste) i policzyć wynikowe wiersze. | K2-3 | `dropDuplicates(["event_id"])`; ranges temp −40..60, hum 0..100, pm25 ≥ 0, battery 0..100, NOT NULL; prints counts + invalid sample |
| 4 | Zapisać oczyszczone dane w formacie **Parquet** w HDFS (1 plik). | K2-4 | `coalesce(1).write.parquet(…/spark_clean_parquet)` |
| 5 | Wyznaczyć **maksymalną wartość pm25** dla dzielnicy **Mokotów** dla czujników z poziomem baterii **≥ 20%**. | K2-5 | constants `AGG1_DISTRICT`, `AGG1_MIN_BATTERY` |
| 6 | Zgrupować dane po **dzielnicy, czujniku i godzinie** i wyznaczyć liczbę pomiarów, średnią temperaturę, średnią wilgotność, max pm25. | K2-6 | `groupBy(district, sensor_id, hour)` |
| 7 | Utworzyć **widok** dostępny z poziomu Spark SQL. | K2-7 | `createOrReplaceTempView("sensors_view")` (+ agg view) |
| 8 | Na podstawie widoku policzyć dla każdej dzielnicy liczbę pomiarów i **liczbę alarmów smogowych (pm25 > 75)**. | K2-8 | `spark.sql(… FROM sensors_view GROUP BY district)` |
| – | **Elementy:** kod, log `spark-submit`, krótkie uzasadnienie kroków czyszczenia (README). | K2-9 (4 pkt!) | `> spark_log.txt 2>&1`, exit 0; justification text in `../../10_theory.md` (Spark → "Cleaning justification") |

K2-9 = 4 pts for **correct run + correct results** → log must be complete, numbers must be consistent (raw − invalid = clean), conditions exactly as in the sheet.
Possible twists: other district/threshold (constants), group by day instead of hour (`date_trunc('day')`), avg instead of max, top-N sensors (`orderBy().limit()`), window per sensor (`2025_warsaw_locations`), stats/median (`2025_diabetes`).

---
## Zadanie 3: Składowanie i analiza danych w Apache HBase (11 pkt.)
| # | Likely wording (PL) | K | Our implementation (`hbase/sensors_hbase.py`) |
|---|---|---|---|
| 1 | Zaprojektować tabelę dla pomiarów z **odpowiednim podziałem na rodziny kolumn** i **kluczem wiersza** (uzasadnić). | K3-1 | key `sensor#timestamp#event_id`; CF `m` measurements, `d` device; zero-padded battery |
| 2 | **Utworzyć lub zastąpić** istniejącą tabelę. | K3-2 (2) | `delete_table(disable=True)` if exists → `create_table` |
| 3 | Wstawić **co najmniej 4 poprawne rekordy** na podstawie danych z Zadania 1/2. | K3-3 (2) | 12 valid rows from real CSV (same validity rules as Spark), `batch()` |
| 4 | Odczytać **całą tabelę**, następnie wyświetlić tylko pomiary z **niskim poziomem baterii (< 20%)**. | K3-4 (2) | `scan()` + `SingleColumnValueFilter('d','battery_level',<,'binary:020',true,true)` |
| 5 | Utworzyć **nowy pomiar na podstawie istniejącego rekordu** (np. ten sam czujnik, nowy czas, zmienione wartości). | K3-5 (2) | `row()` → copy → new key `…-new`, pm25 ×1.1, battery −1 |
| 6 | Ponownie odczytać **wszystkie dane wybranego czujnika**; dołączyć log i zrzut z HBase Shell. | K3-6 (2) | `scan(row_prefix=b"S03#")` + shell `ROWPREFIXFILTER` screenshot |

Possible twists: filter by district (`SingleColumnValueFilter('d','district',=,'binary:Wola')`), time range for a sensor (`row_start`/`row_stop`, see `2024_retake_wifi_nasa`), delete lowest/oldest (`2025_diabetes`, `2022_olist`), add column to matching rows (`2025_warsaw_locations`), update 2 columns (`2024_retake`).

---
## Oral / README questions the tutor may ask (answers in `../../10_theory.md`)
1. Why `Keep Source File=false` and why a file filter? (no re-reads; `.tmp` = half-written)
2. Why ListHDFS and not GetHDFS for Flow 2? (GetHDFS deletes raw; ListHDFS keeps state)
3. Why `1.8` and not `9/5`? Why NULL for 999? (integer division; sentinel error code)
4. Avro vs Parquet – when which? (row/write-heavy vs columnar/analytics)
5. Why `coalesce(1)` and not `repartition(1)`? (no full shuffle)
6. Why dedup if 0 duplicates? (at-least-once ingestion may resend)
7. Row key: why `sensor#time` and not `time#sensor`? (prefix scan per sensor; time-first = hotspot on one region)
8. Why zero-pad battery? (byte-wise comparison)
9. Why HDFS dislikes many small files? (NameNode RAM; one task per file)
