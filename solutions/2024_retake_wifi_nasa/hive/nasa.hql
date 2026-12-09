-- Jan 2024 retake, Task 2a: NASA meteorites in Hive
-- Run: beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f nasa.hql 2>&1 | tee hive_log.txt
-- Input: /user/vagrant/csv_data/NASA.csv (from NiFi, header:
--        name,id,nametype,recclass,mass,fall,year,reclat,reclong)

CREATE DATABASE IF NOT EXISTS exam;
USE exam;

DROP TABLE IF EXISTS meteorites;
-- OpenCSVSerde handles quoted names with commas; it reads every column as STRING
CREATE TABLE meteorites (
  name STRING, id STRING, nametype STRING, recclass STRING, mass STRING,
  fall STRING, `year` STRING, reclat STRING, reclong STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
TBLPROPERTIES ("skip.header.line.count" = "1");

-- LOAD from HDFS MOVES the file -> copy first to keep csv_data intact
-- (shell: hdfs dfs -cp /user/vagrant/csv_data/NASA.csv /user/vagrant/nasa_load.csv)
LOAD DATA INPATH '/user/vagrant/nasa_load.csv' OVERWRITE INTO TABLE meteorites;

SELECT COUNT(*) AS total FROM meteorites;
SELECT * FROM meteorites LIMIT 5;

-- Q1: entries per recclass
SELECT recclass, COUNT(*) AS n
FROM meteorites GROUP BY recclass ORDER BY n DESC LIMIT 50;

-- Q2: entries per year where fall = "Fell"
SELECT substr(`year`, 1, 4) AS yr, COUNT(*) AS n
FROM meteorites
WHERE fall = 'Fell' AND `year` IS NOT NULL AND `year` <> ''
GROUP BY substr(`year`, 1, 4) ORDER BY yr;

-- Q3: 2-D grid of total mass on rounded coordinates
SELECT ROUND(CAST(reclat AS DOUBLE))  AS lat,
       ROUND(CAST(reclong AS DOUBLE)) AS lon,
       ROUND(SUM(CAST(mass AS DOUBLE)), 1) AS total_mass,
       COUNT(*) AS n
FROM meteorites
WHERE reclat <> '' AND reclong <> '' AND mass <> ''
GROUP BY ROUND(CAST(reclat AS DOUBLE)), ROUND(CAST(reclong AS DOUBLE))
ORDER BY total_mass DESC LIMIT 50;
