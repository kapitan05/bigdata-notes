# 2026-27 sensors · END-TO-END RUNBOOK (verified live on vl04, 2026-12-05)

Exact order. `PC$` = uni PC (Windows PowerShell, pendrive `E:`), `VM$` = ssh session on the VM.
Details/justifications per step → `README.md`. NiFi clicks → README "Task 1".

## 0 · Connect + copy files (2 min)
**If the VM is your prepared one:** scripts are already in `~/notes/` (sensors_spark.py, sensors_hbase.py, sensors_hbase.hb, sensor_generator) → skip the scp lines, and in §1 use `cp ~/notes/sensors_spark.py ~/exam/2_spark/; cp ~/notes/sensors_hbase.* ~/exam/3_hbase/`.
```powershell
PC$ ssh vagrant@vl04.mini.pw.edu.pl                     # pw vagrant  (from home: ssh -J mini ...)
PC$ scp E:\notes\solutions\prep_notes\spark\sensors_spark.py vagrant@vl04.mini.pw.edu.pl:~/
PC$ scp E:\notes\solutions\prep_notes\hbase\sensors_hbase.* vagrant@vl04.mini.pw.edu.pl:~/
PC$ scp E:\notes\solutions\prep_notes\sensor_generator vagrant@vl04.mini.pw.edu.pl:~/   # only if not on VM
```
Browser: `http://vl04.mini.pw.edu.pl:9443/nifi` (from home: tunnel, see `00_vm_access.md`).

## 1 · Environment (K1-1)
```bash
VM$ bigdata-status
VM$ ss -ltn | grep -E ':(9443|9870|16010|8088)\b'    # all 4 must be listed; else: sudo bigdata-start
VM$ hdfs dfsadmin -safemode get                       # OFF
VM$ mkdir -p ~/exam/{1_nifi,2_spark,3_hbase} ~/nifi_errors
VM$ mv ~/sensors_spark.py ~/exam/2_spark/; mv ~/sensors_hbase.* ~/exam/3_hbase/
VM$ mv ~/sensor_generator ~/exam/ 2>/dev/null; cd ~/exam && chmod +x sensor_generator
VM$ nohup ./sensor_generator > generator.log 2>&1 &   # survives ssh disconnect
VM$ ./sensor_generator status                         # "<pid> Running"  ("Stopped" = not started)
VM$ ls ~/sensor_input | head -3; head -2 ~/sensor_input/measurements_*.csv | head -3   # check header!
VM$ ./sensor_generator pause                          # while building the flow
VM$ hdfs dfs -mkdir -p /user/vagrant/sensors/{raw,avro,parquet}
VM$ hdfs dfs -chmod -R 777 /user/vagrant/sensors
VM$ hdfs dfs -ls /user/vagrant/sensors
```

## 2 · NiFi (K1-2 … K1-6) – build per README Task 1. Verified gotchas:
- ListHDFS **File Filter Mode = `Files Only`** (default → 0 files, silently).
- ListHDFS/FetchHDFS/PutHDFS all need **Hadoop Configuration Resources = `#{hadoop.conf}`**.
- QueryRecord SQL: `CAST(ROUND(temperature * 1.8 + 32, 1) AS DOUBLE)` (else Avro stores bytes).
- Enable all 4 controller services (CSVReader, AvroRecordSetWriter, AvroReader, ParquetRecordSetWriter) with ⚡.
- Test: right-click processor → Run Once, one by one; then select all → ▶.

## 3 · Run + validate (K1-7, K1-8)
```bash
VM$ cd ~/exam && ./sensor_generator resume ; sleep 60
VM$ ls ~/sensor_input | wc -l                                         # ~0-2 (GetFile consumes)
VM$ hdfs dfs -count /user/vagrant/sensors/raw /user/vagrant/sensors/avro /user/vagrant/sensors/parquet
VM$ hdfs dfs -ls /user/vagrant/sensors/raw | tail -3                  # measurements_20261205_165124_000061.csv
VM$ hdfs dfs -cat "$(hdfs dfs -ls -C /user/vagrant/sensors/raw | tail -1)" | head -3
VM$ hdfs dfs -text "$(hdfs dfs -ls -C /user/vagrant/sensors/avro | tail -1)" 2>/dev/null | head -2
#    expect ..."temperature_f":{"double":77.4}
VM$ hdfs dfs -text '/user/vagrant/sensors/avro/*.avro' 2>/dev/null | grep -m1 '"double":999.0'
#    expect ..."temperature_f":null      (proves "poprawnie obliczona")
VM$ ls ~/nifi_errors                                                  # empty
```
(`text: Unable to write to output stream` after `| head` = harmless.)
Screenshots → `~/exam/1_nifi/` (taken on PC, see §6): canvas all green with counters; the commands above.

## 4 · Export flow (K1-9)
- Inside group: Ctrl+A → right-click → **Create template** → name `IMIE_NAZWISKO_NRINDEKSU` → ☰ → **Templates** → download ⬇.
- Back on root canvas: right-click the group → **Download flow definition** → JSON.
- Both land in the PC's Downloads → copy into the results folder on PC.
```bash
VM$ history > ~/exam/1_nifi/commands.txt          # "lista poleceń konsolowych"
```

## 5 · Spark (K2-1 … K2-9) – verified: ~1-2 min on YARN, exit 0
Before: edit constants at top of the script if the sheet differs (`AGG1_DISTRICT`, `AGG1_MIN_BATTERY`, ranges): `nano ~/exam/2_spark/sensors_spark.py`.
```bash
VM$ cd ~/exam/2_spark
VM$ spark-submit sensors_spark.py /user/vagrant/sensors > spark_log.txt 2>&1 ; echo "exit $?"
VM$ grep -vE 'INFO|WARN' spark_log.txt | less        # sections "==== K2-x ====" with results
VM$ hdfs dfs -ls /user/vagrant/sensors/spark_clean_parquet   # _SUCCESS + 1 part file
```
- No pyspark shell needed: `spark-submit` runs the .py (default master = YARN; if it hangs on "ACCEPTED": add `--master local[*]`).
- Verified output: 136 files, 40 959 rows, 0 dup, 4 034 invalid, 36 925 clean, max pm25 Mokotow = 150.0, group table, view, SQL.
- Interactive alternative (debug only): `pyspark` → paste code; `exit()`.

## 6 · HBase (K3-1 … K3-6) – verified, exit 0
```bash
VM$ hbase-daemon.sh start thrift                     # NOT started by bigdata-start
VM$ sleep 5; ss -ltn | grep ':9090'                  # Thrift port listening
VM$ ~/venv/bin/python -c 'import happybase' 2>/dev/null && echo ok || {
      python3 -m venv ~/venv && ~/venv/bin/pip install happybase ; }   # offline: --no-index --find-links <wheels>
VM$ cd ~/exam/3_hbase
VM$ hdfs dfs -cat '/user/vagrant/sensors/raw/*.csv' 2>/dev/null | head -300 > sensors_sample.csv
VM$ ~/venv/bin/python sensors_hbase.py sensors_sample.csv > hbase_log.txt 2>&1 ; echo "exit $?"
VM$ less hbase_log.txt
VM$ grep "based on" hbase_log.txt                    # sensor used in K3-5/K3-6, e.g. S03
VM$ echo "scan 'sensor_measurements', {ROWPREFIXFILTER => 'S03#'}" | hbase shell -n   # screenshot (K3-6)
```
- Quotes around `'/…/*.csv'` are needed (HDFS glob, not shell glob).
- No Python/pip at all → `hbase shell -n sensors_hbase.hb > hbase_shell_log.txt 2>&1` (static rows, sensor S07).
- Verified output: 12 rows inserted; battery<20 filter → 6 rows; new row from existing (S03…-new); prefix scan S03 → 2 rows.

## 7 · Stop + collect + zip
```bash
VM$ cd ~/exam && ./sensor_generator stop
VM$ ls -R ~/exam
```
```powershell
PC$ mkdir E:\NAZWISKO_IMIE_NRINDEKSU
PC$ scp -r vagrant@vl04.mini.pw.edu.pl:~/exam/* E:\NAZWISKO_IMIE_NRINDEKSU\
# add: screenshots (Win+Shift+S → paste in Paint → save PNG), template XML, flow JSON from Downloads
PC$ Compress-Archive -Path E:\NAZWISKO_IMIE_NRINDEKSU\* -DestinationPath E:\NAZWISKO_IMIE_NRINDEKSU.zip
```
Upload zip to Teams/LeON. (Linux PC: `zip -r NAZWISKO_IMIE_NRINDEKSU.zip folder/`.)

Final folder:
```
1_nifi/  commands.txt  template.xml  flow.json  canvas.png  hdfs_ls.png  avro_content.png
2_spark/ sensors_spark.py  spark_log.txt
3_hbase/ sensors_hbase.py  hbase_log.txt  sensors_sample.csv  hbase_shell.png
README.md  (short: cleaning rules justification, rowkey/CF design – copy from README.md K2-3 / K3-1)
```
