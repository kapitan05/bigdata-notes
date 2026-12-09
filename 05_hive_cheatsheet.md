# 05 · Hive cheat sheet (asked once, Jan 2024: HQL script + log)

```bash
beeline -u jdbc:hive2://localhost:10000/ -n vagrant                 # interactive
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f nasa.hql 2>&1 | tee hive_log.txt
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -e 'SHOW TABLES;'
beeline ... --hivevar LIMIT=5 -f s.hql      # in script: ${hivevar:LIMIT}
```

```sql
CREATE DATABASE IF NOT EXISTS exam;  USE exam;

-- managed table + LOAD (CSV with header, quoted fields -> OpenCSVSerde, all columns STRING)
CREATE TABLE IF NOT EXISTS meteorites (
  name STRING, id INT, nametype STRING, recclass STRING, mass DOUBLE,
  fall STRING, `year` STRING, reclat DOUBLE, reclong DOUBLE)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ("skip.header.line.count"="1");
LOAD DATA INPATH '/user/vagrant/csv_data/NASA.csv' INTO TABLE meteorites;      -- HDFS (moves the file!)
-- LOAD DATA LOCAL INPATH '/home/vagrant/x.csv' OVERWRITE INTO TABLE t;          -- local

-- quoted CSV:
-- ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
-- WITH SERDEPROPERTIES ("separatorChar"=",", "quoteChar"="\"")

-- external table over a dir (NiFi output; lab 4)
CREATE EXTERNAL TABLE t_parq (a STRING, b DOUBLE) STORED AS PARQUET
LOCATION '/user/vagrant/nifi_out/parquet';

-- queries from the 2024 sheet
SELECT recclass, COUNT(*) AS n FROM meteorites GROUP BY recclass ORDER BY n DESC;
SELECT substr(`year`,1,4) AS yr, COUNT(*) FROM meteorites WHERE fall = 'Fell' GROUP BY substr(`year`,1,4) ORDER BY yr;
SELECT ROUND(reclat) AS lat, ROUND(reclong) AS lon, SUM(mass) AS total_mass
FROM meteorites WHERE reclat IS NOT NULL GROUP BY ROUND(reclat), ROUND(reclong);

CREATE TABLE t2 STORED AS PARQUET AS SELECT * FROM meteorites;     -- CTAS
INSERT OVERWRITE TABLE t2 SELECT * FROM meteorites WHERE mass > 1000;
DESCRIBE FORMATTED meteorites;   SHOW TABLES;   DROP TABLE IF EXISTS t2;
```
Remember:
- `LOAD DATA INPATH` (from HDFS) **moves** the file into the warehouse.
- An EXTERNAL table is metadata only: `DROP` leaves the files.
- Reserved words (`year`, `time`, `timestamp`) need `backticks`.
