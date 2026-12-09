# 2025 (LeON) · UCI Diabetes – many small files

Sheet: `previous_tasks/2025-2026/2025-2026.pdf` · data: UCI dataset 34 (download at home! not in `Dane/`) → put `diabetes.zip` / `Diabetes-Data/` on the pendrive.

**NEW here (not in other solutions)**
- NiFi: **MergeContent with Correlation Attribute** (`dataset.name`), adding a **custom attribute** for grouping, adding a **column with the source filename via ReplaceText line-by-line**, **explain small-files problem** (text below).
- Spark: **headerless TSV with explicit schema**, `input_file_name()` + **count of merged files**, **descriptive stats incl. median** (`percentile_approx`), dirty numeric values (`"0Hi"`) → `try_cast`, invalid dates → `CORRECTED` parser policy, **pivot pre/post meal** for "change of glucose", per-patient counts.
- HBase: **sparse rows** (only some rows are glucose), **delete N lowest by value** (client-side sort), **year-range filter** (two `SingleColumnValueFilter` combined with `AND`), HBase-shell screenshot.

**Reused**: PutHDFS, Parquet write (sensors), temp view + SQL (sensors/delivery).

Data facts (UCI 34, check with `head` on the VM):
- `Diabetes-Data/data-01 … data-70` (70 patients), **tab-separated, no header**: `date  time  code  value`, e.g. `04-21-1991	9:09	58	100`.
- Also `Data-Codes`, `Domain-Description`, `README-DIABETES` in the same dir → exclude in GetFile filter (`data-\d+`).
- Codes: 33/34/35 insulin doses; **48, 57 = unspecified BG**; **58 pre-breakfast, 59 post-breakfast, 60 pre-lunch, 61 post-lunch, 62 pre-supper, 63 post-supper, 64 pre-snack**; **65 hypoglycemic symptoms**; 66–72 meals/exercise/events.
- Dirty: some values like `0Hi`, `0Lo`, `3A`; impossible dates like `06-31-1991`; glucose 0.
- Hypoglycemia: event code 65 **or** BG < 70 mg/dl (report both, say which in README).

## Small-files answer (paste into README)
HDFS keeps the metadata of every file, directory and block in the **NameNode RAM** (~150 B per object). Thousands/millions of small files (≪ 128 MB block) exhaust the NameNode heap, slow listing and RPCs, and every file becomes one block = one map task / Spark partition → huge scheduling overhead and many disk seeks instead of sequential reads. Therefore small files are merged before landing (NiFi MergeContent/MergeRecord), or packed into container formats (Avro, Parquet, SequenceFile, HAR), or compacted by a batch job.

## Task 1 · NiFi
```bash
mkdir -p ~/diabetes_in && cd ~/diabetes_in && unzip -o ~/diabetes.zip && ls | head
hdfs dfs -mkdir -p /user/vagrant/data/diabetes/raw && hdfs dfs -chmod -R 777 /user/vagrant/data
```
`~/data/diabetes/raw/` in the sheet = HDFS home `/user/vagrant/data/diabetes/raw`.
```
GetFile → UpdateAttribute(dataset.name) → ReplaceText(add filename column) → MergeContent → UpdateAttribute(filename) → PutHDFS
```
| Processor | Properties |
|---|---|
| GetFile | Input `/home/vagrant/diabetes_in/Diabetes-Data`, File Filter `data-\d+`, Keep Source `false` (or true for re-runs), Batch Size `100` |
| UpdateAttribute | `dataset.name` = `diabetes` |
| ReplaceText | Replacement Strategy `Regex Replace`, **Evaluation Mode `Line-by-Line`**, Search Value `^(.+)$`, Replacement Value `$1;${filename}` (`;` because a tab is hard to type in the UI; the Spark/HBase scripts split on tab **or** `;`) |
| MergeContent | Merge Strategy `Bin-Packing Algorithm`, **Merge Format `Binary Concatenation`**, **Correlation Attribute Name `dataset.name`**, Minimum Number of Entries `10`, Maximum Number of Entries `35`, Max Bin Age `30 sec`, Delimiter Strategy `Text`, Demarcator = Shift+Enter (files may lack trailing newline) |
| UpdateAttribute | `filename` = `diabetes_${now():format('yyyyMMdd_HHmmss_SSS')}.tsv` |
| PutHDFS | Directory `/user/vagrant/data/diabetes/raw`, Conflict `replace` |

Check:
```bash
hdfs dfs -ls /user/vagrant/data/diabetes/raw            # 2-7 big files instead of 70
hdfs dfs -cat /user/vagrant/data/diabetes/raw/* | head -3
hdfs dfs -cat /user/vagrant/data/diabetes/raw/* | wc -l
hdfs dfs -count /user/vagrant/data/diabetes/raw          # dirs files bytes
```

## Task 2 · Spark: `spark/diabetes_spark.py`
```bash
spark-submit diabetes_spark.py /user/vagrant/data/diabetes 2>&1 | tee spark_log.txt
```
README justification (copy): cast to numbers because TSV is text; drop rows whose value is non-numeric (`0Hi`), whose date is impossible, and glucose ≤ 0 or > 600 mg/dl (physiologically impossible); keep insulin/event rows but stats only on BG codes. `file_origin` = merged HDFS file, `src_file` = original patient file (from NiFi column).

## Task 3 · HBase: `hbase/diabetes_hbase.py` (+ screenshot of `scan 'diabetes_data'` in `hbase shell`)
```bash
hdfs dfs -cat /user/vagrant/data/diabetes/raw/* | head -300 > ~/diab_sample.tsv
hdfs dfs -cat /user/vagrant/data/diabetes/raw/* | grep -E -- '-19(89|90)\s' | head -10 > ~/diab_8990.tsv
cat ~/diab_8990.tsv ~/diab_sample.tsv > ~/diab_mix.tsv   # so the year filter finds rows
~/venv/bin/python diabetes_hbase.py ~/diab_mix.tsv 2>&1 | tee hbase_log.txt
```
Key `<patient>#<yyyyMMddHHmm>#<code>`. `measurement_timestamp` stored as `yyyy-MM-dd HH:mm` → string compare works for year range: `>= '1989'` AND `< '1991'`.
