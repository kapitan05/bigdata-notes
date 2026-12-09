# 20 · Past tasks: what repeats

Format: **120 min, 3 tasks, 35 pkt** (NiFi+HDFS 12 · Spark 12 · HBase 11). Submit `NAZWISKO_IMIE_NRINDEKSU.zip` via Teams or LeON.
Since 2026 grading is a rubric (K1-x…K3-x, about 1 pt each). Every listed step must be **visible** in a log or screenshot.

| Year | Data | NiFi twist | Spark twist | HBase twist |
|---|---|---|---|---|
| 2020 | UK road accidents | GetFile→HDFS, CSV→Avro+JSON | avg by day of week, saveAsTable, max speed → HDFS | Java, 3 CFs, update row 1 |
| 2022 (1) | F1 zip + sample.json | unzip every 60 s via script, JSON→Avro, date in name | join 3, Parquet, avg lap speed 2008–09, view | fill empty cells from another row |
| 2022 (2) / 2023 ×2 / 2024 ×2 | **DeliveryCenter** + news/pokemon.json | script HDFS→local export, GetFile no-keep, orders→facts+ts, JSON→Avro+Parquet | dedup channels, join month, ORC, max CANCELED/OWN, group, view, avg per segment | scan month, zero/split amount + duplicate |
| 2022 (3) | Olist | copy with `ready_` prefix every 60 s, skip one file, JSON→CSV+Parquet | dedup sellers, ≥2018, Parquet, max freight SP/RJ | delete 2 oldest, insert + update |
| 2024 Jan (retake) | WIFI + NASA | script mkdir HDFS, JSON→Avro, JSON→CSV | **Hive** HQL + Spark grid + temp view | key-range scan, update 2 cols |
| 2025 (LeON) | Diabetes (UCI) | MergeContent + correlation attr + **explain small-files** | stats glucose pre/post, Parquet, view | delete 2 lowest glucose, year filter |
| 2025 (Wrona 1) | Warsaw bus/tram JSON | UnpackContent, SplitJson, EvaluateJsonPath, RouteOnAttribute regex, CSV, Funnel | bbox filter, latest per vehicle, 15-min windows | add `depot` column for line 1 |
| 2025 (Wrona 2) | Barcelona bikes REST | InvokeHTTP 60 s, SplitJson, length(), CSV ≥50 rows | is_renting, occupancy %, buckets | add `is_full` |
| **2026** | **sensor_generator** (CSV every 5 s) | cyclic read no-keep, filter, replace timestamp, raw; +temp column, Avro+Parquet | dedup+filter invalid, Parquet, max pm25 w/ cond, group, view, SQL | CF+rowkey design, battery filter, new row from existing, per-sensor read |

Constants every year → have them ready:
1. HDFS mkdir/put/ls commands (screenshots).
2. NiFi: GetFile → (UpdateAttribute rename) → ConvertRecord (Avro/Parquet/CSV) → PutHDFS; template/flow export.
3. Spark: read many CSV → schema/count → dedup/clean/join → write Parquet/ORC (1 file) → max with filter → groupBy agg → temp view → SQL on view.
4. HBase: create-or-replace → batch put ≥4 → scan with filter/prefix → modify (update/delete/duplicate/new col) → re-read changed rows.
