# Dec 2020 · UK Road Safety 2018 (Accidents / Casualties / Vehicles) · **Java HBase**

Sheet: `previous_tasks/2020-2021/2020-2021.pdf` · data: data.gov.uk "Road Safety Data" 2018 (**not in `Dane/`**).

**NEW here (not in other solutions)**
- HDFS: **put a file with console commands** into `/user/<user>/prog` (rest via NiFi) – simplest sheet.
- NiFi: **one CSV → two formats (Avro + JSON)** from one GetFile; plain file copy.
- Spark: **avg per category (day of week)**, **count with condition per group**, **persistent SQL table `saveAsTable`** (not a temp view!), **join + max per (day, type) written to HDFS**; **coded values** (1=Sunday…, police attended 1=yes).
- HBase: **Java client** (`javac -cp "$(hbase classpath)"`, as in lab 5) with **3 column families**, **first N rows** (`Scan.setLimit`), update row 1, full scan.

**Reused**: everything else is the basic pattern (see 2026 sensors).

Data facts (2018 files; newer downloads use lowercase names – the Spark script lowercases all headers):
- Accidents: `Accident_Index, …, Police_Force, Accident_Severity, Number_of_Vehicles, Number_of_Casualties, Date (dd/MM/yyyy), Day_of_Week (1=Sun…7=Sat), Time, …, Speed_limit, …, Did_Police_Officer_Attend_Scene_of_Accident (1 yes, 2 no, 3 self-reported), …`
- Casualties: `Accident_Index, Vehicle_Reference, Casualty_Reference, Casualty_Class, Sex_of_Casualty, Age_of_Casualty, …, Casualty_Type, …`
- Vehicles: `Accident_Index, Vehicle_Reference, Vehicle_Type, …, Journey_Purpose_of_Driver, Sex_of_Driver, Age_of_Driver, Age_Band_of_Driver, Engine_Capacity_(CC), Propulsion_Code, Age_of_Vehicle, …`
- `-1` = missing in the DfT coding.

## Task 1 · HDFS + NiFi
```bash
mkdir -p ~/acc_in && cp ~/Accidents.csv ~/Casualties.csv ~/Vehicles.csv ~/acc_in/   # names as downloaded
hdfs dfs -mkdir -p /user/vagrant/prog
hdfs dfs -put -f ~/acc_in/Accidents.csv /user/vagrant/prog/
hdfs dfs -chmod 777 /user/vagrant/prog
hdfs dfs -ls /user/vagrant/prog
```
```
GetFile(Vehicles\.csv) → PutHDFS(/user/vagrant/prog)                                      (4a)

GetFile(Casualties\.csv) ─┬▶ ConvertRecord(CSVReader → AvroRecordSetWriter)  → UpdateAttribute(Casualties.avro) → PutHDFS(prog)
                          └▶ ConvertRecord(CSVReader → JsonRecordSetWriter)  → UpdateAttribute(Casualties.json) → PutHDFS(prog)   (4b)
```
- CSVReader: Infer Schema, header true. JsonRecordSetWriter: Output Grouping `One Line Per Object`.
- `filename` = `${filename:substringBefore('.')}.avro` / `.json`.
- Infer Schema trap: header names with `(` `)` or `-` (e.g. `Engine_Capacity_(CC)`, `Vehicle_Location-Restricted_Lane`) are **invalid Avro names** → only matters for Vehicles→Avro (not asked). If it happens: CSVReader Schema Access `Use String Fields From Header`.

Check: `hdfs dfs -ls /user/vagrant/prog; hdfs dfs -text /user/vagrant/prog/Casualties.avro | head -2; hdfs dfs -cat /user/vagrant/prog/Casualties.json | head -2`.

## Task 2 · Spark: `spark/accidents_spark.py`
```bash
hdfs dfs -put -f ~/acc_in/Casualties.csv /user/vagrant/prog/    # if NiFi only wrote avro/json
spark-submit accidents_spark.py /user/vagrant/prog 2>&1 | tee spark_log.txt
```

## Task 3 · HBase (Java): `hbase/VehiclesHBase.java`
```bash
mkdir -p ~/hb && cp VehiclesHBase.java ~/hb && cd ~/hb
javac -cp "$(hbase classpath)" VehiclesHBase.java
java -Dhadoop.root.logger=WARN,console -cp "$(hbase classpath):." VehiclesHBase ~/acc_in/Vehicles.csv 2>&1 | tee hbase_log.txt
```
Key `<Accident_Index>#<Vehicle_Reference>`. CFs: `acc` (accident link + manoeuvre/impact), `veh` (vehicle: type, engine, age…), `drv` (driver: sex, age, journey purpose; 3 versions kept → update visible with VERSIONS).
Python variant = any other `*_hbase.py` (same steps: create-or-replace, put, `scan(limit=2)`, put, scan).
