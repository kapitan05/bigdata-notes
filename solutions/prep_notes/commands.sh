#!/bin/bash
# 2026-27 sensors – every console command in order (= "lista poleceń konsolowych")
# Not meant to run blindly in one go: copy block by block.

# VERIFIED order + outputs: see RUNBOOK.md
# ---------- 0. env check ----------
bigdata-status
sudo bigdata-start                      # if something is down
hdfs dfsadmin -safemode get

# ---------- K1-1 generator + HDFS dirs ----------
mkdir -p ~/exam/{1_nifi,2_spark,3_hbase} && cd ~/exam
cp ~/notes/solutions/prep_notes/sensor_generator . && chmod +x sensor_generator
nohup ./sensor_generator > generator.log 2>&1 &
./sensor_generator status
ls -la ~/sensor_input | head
./sensor_generator pause                # while building the flow
hdfs dfs -mkdir -p /user/vagrant/sensors/{raw,avro,parquet}
hdfs dfs -chmod -R 777 /user/vagrant/sensors
hdfs dfs -ls /user/vagrant/sensors
mkdir -p /home/vagrant/nifi_errors

# ---------- build NiFi flow in UI, start it ----------
./sensor_generator resume

# ---------- K1-7/8 validation ----------
ls ~/sensor_input
hdfs dfs -ls -R /user/vagrant/sensors | head -40
hdfs dfs -count /user/vagrant/sensors/raw /user/vagrant/sensors/avro /user/vagrant/sensors/parquet
hdfs dfs -cat "$(hdfs dfs -ls -C /user/vagrant/sensors/raw | tail -1)" | head -5
hdfs dfs -text "$(hdfs dfs -ls -C /user/vagrant/sensors/avro | tail -1)" | head -3
./sensor_generator stop

# ---------- task 2 ----------
cp ~/notes/solutions/prep_notes/spark/sensors_spark.py ~/exam/2_spark/
cd ~/exam/2_spark
spark-submit sensors_spark.py /user/vagrant/sensors 2>&1 | tee spark_log.txt
hdfs dfs -ls /user/vagrant/sensors/spark_clean_parquet

# ---------- task 3 ----------
hbase-daemon.sh start thrift
cd ~/exam/3_hbase
cp ~/notes/solutions/prep_notes/hbase/sensors_hbase.* .
hdfs dfs -cat '/user/vagrant/sensors/raw/*.csv' 2>/dev/null | head -300 > sensors_sample.csv
~/venv/bin/python sensors_hbase.py sensors_sample.csv 2>&1 | tee hbase_log.txt
echo "scan 'sensor_measurements', {ROWPREFIXFILTER => 'S03#'}" | hbase shell -n   # screenshot; sensor = 'based on' line in hbase_log.txt

# ---------- pack ----------
cd ~ && zip -r NAZWISKO_IMIE_NRINDEKSU.zip exam/
