# Big Data lab · notes (copy whole folder to pendrive)

| File | What |
|---|---|
| `00_vm_access.md` | connect from uni PC, ports, tunnels, scp, offline pip, screenshots, zip |
| `01_hdfs_cheatsheet.md` | hdfs dfs commands |
| `02_nifi_cheatsheet.md` | processors + properties, EL, record services, **recipes for every past sheet** |
| `03_spark_cheatsheet.md` | PySpark read/clean/join/agg/window/view + per-sheet recipes |
| `04_hbase_cheatsheet.md` | shell + HappyBase + typical operations |
| `06_nifi_processor_mapping.md` | **sheet phrase → processor → property → why**; relationships; 2026 criteria mapping |
| `07_happybase_lesson.md` | **HappyBase lesson**: data model, each call ↔ shell, filter syntax, sheet-phrase patterns, exercises |
| `08_my_walkthrough.md` | **My walkthrough**: connect → NiFi Flow 1/2 click-by-click → Spark → HBase |
| `05_hive_cheatsheet.md` | beeline, HQL (2024 retake) |
| `10_theory.md` | concise theory: HDFS, small files, formats, NiFi, Spark, Hive, HBase, Kafka |
| `20_past_tasks_overview.md` | what repeats 2020–2026 |
| **`solutions/README.md`** | **index: "sheet asks for X" → which solution to copy from** |
| `solutions/prep_notes/` | **this year's task**: **RUNBOOK.md (verified end-to-end steps)**, README walk-through, commands.sh, Spark, HBase (py + shell), generator, sample data |
| `solutions/delivery_center/` | the most repeated sheet (5×): README, Spark, HBase |
| `solutions/2025_*`, `2024_*`, `2022_*`, `2020_*` | every other past sheet solved (README + Spark + HBase; Hive 2024; Java HBase 2020) |
| `pendrive_extras/` | put offline wheels / extra PDFs here |

## Exam-day plan (120 min)
| min | |
|---|---|
| 0–5 | ssh, `bigdata-status`, `sudo bigdata-start`, `hbase-daemon.sh start thrift`, scp notes to VM, `mkdir ~/exam` |
| 5–45 | Task 1 NiFi: dirs → flow 1 → flow 2 → run → screenshots → export template |
| 45–75 | Task 2 Spark: adapt script, `spark-submit … \| tee log` |
| 75–105 | Task 3 HBase: adapt script, run, shell screenshot |
| 105–120 | README, zip, upload. **Upload partial zip early (~90 min)** if allowed. |

Rules: read the sheet first and rename paths/columns in the scripts. Points are given per visible step, so print every intermediate result.

## Before the lab (at home, with internet)
1. Copy the `notes/` folder and the lab PDFs (`labs/`, `lectures/`) to the pendrive.
2. On the VM (while it still has internet, if it does): `python3 -m venv ~/venv && ~/venv/bin/pip install happybase`.
3. Offline wheels for the uni VM: see `00_vm_access.md` §5.
4. Build the 2026 NiFi flow once on the VM and export the template XML to `solutions/prep_notes/nifi/`. You can then upload it at the exam.
5. Run both Spark scripts and both HBase scripts once on the VM. Fix anything that breaks.
