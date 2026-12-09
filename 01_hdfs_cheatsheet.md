# 01 · HDFS cheat sheet

Home in HDFS = `/user/vagrant` (relative paths resolve there). `~` in a task ("~/data/x") = `/user/vagrant/data/x` in HDFS.

```bash
hdfs dfs -mkdir -p /user/vagrant/prog/{raw,facts,reference}   # dirs (brace expansion by bash)
hdfs dfs -put  local.csv  /user/vagrant/prog/                  # upload (fails if exists)
hdfs dfs -put -f local.csv /user/vagrant/prog/                 # overwrite
hdfs dfs -copyFromLocal / -copyToLocal                         # = put / get
hdfs dfs -get  /user/vagrant/prog/x.csv ./                     # download
hdfs dfs -getmerge /user/vagrant/prog/raw ./all.csv            # many files -> 1 local
hdfs dfs -ls -R /user/vagrant/prog                             # list recursive
hdfs dfs -ls -h /user/vagrant/prog                             # human sizes
hdfs dfs -du -h -s /user/vagrant/prog                          # dir size
hdfs dfs -count /user/vagrant/prog/raw                         # dirs files bytes
hdfs dfs -cat  /user/vagrant/prog/x.csv | head                 # view
hdfs dfs -tail /user/vagrant/prog/x.csv
hdfs dfs -text /user/vagrant/prog/x.avro | head                # decodes avro/seq/gz
hdfs dfs -mv / -cp / -rm / -rm -r -skipTrash
hdfs dfs -chmod -R 777 /user/vagrant/prog                      # if NiFi gets Permission denied
hdfs dfs -stat "%n %b %r %o" /user/vagrant/prog/x.csv          # name size replication blocksize
hdfs fsck /user/vagrant/prog -files -blocks -locations          # blocks
hdfs dfs -df -h                                                 # free space
hdfs dfsadmin -report
hdfs dfsadmin -safemode get | leave
```

Parquet/ORC check without Spark:
```bash
hdfs dfs -ls /user/vagrant/x/out.parquet     # part-*.parquet + _SUCCESS
```

"Script that downloads HDFS dir to local, replacing last version" (DeliveryCenter task):
```bash
#!/bin/bash
# ~/scripts/export_reference.sh
rm -rf /home/vagrant/export && mkdir -p /home/vagrant/export
hdfs dfs -get /user/vagrant/reference/* /home/vagrant/export/
```
(`ExecuteProcess` in NiFi needs full path: `/usr/local/hadoop/bin/hdfs`, since NiFi has no login PATH.)

## Screenshot for "weryfikacja HDFS"
```bash
hdfs dfs -ls -R /user/vagrant/sensors
hdfs dfs -cat "$(hdfs dfs -ls -C /user/vagrant/sensors/raw | tail -1)" | head -5   # -C = paths only
```
