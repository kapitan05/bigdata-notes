# 10 · Theory (concise, for "wyjaśnij…" questions and README justifications)

## Big Data & Lambda architecture (lecture 10/15)
- **3V/5V**: Volume, Velocity, Variety (+ Veracity, Value). Data that does not fit the processing or storage capacity of one machine.
- **Lambda**: *batch layer* (master dataset, immutable, append-only; HDFS + Spark/Hive), *speed layer* (real-time views; Kafka + Spark Streaming/Flink), *serving layer* (queryable views; HBase, Hive tables).
  - NiFi = ingestion in front of both layers.
  - **Kappa** = a stream-only variant.
- Course stack: NiFi (ingest) → HDFS (storage) → Hive/Spark (batch analysis) → HBase (random read/write serving) → Kafka (stream buffer).

## HDFS
- **NameNode** holds the metadata: namespace, file→blocks map, block locations. It runs in RAM, with an fsimage + edit log on disk. **DataNodes** store the blocks and send heartbeats and block reports. **Secondary NN** merges the edit log into fsimage; it is a checkpoint, *not* a hot standby. HA = Standby NN + JournalNodes.
- **Block** = 128 MB by default (`dfs.blocksize`). **Replication** = 3 by default; 1 on our single-node VM.
  - Rack awareness: replica 1 on the local node, replicas 2 and 3 on another rack.
- **Write once, read many**: append is possible, random update is not. Optimized for throughput, not latency. Data locality: move the computation to the data.
- **Small files problem** (2025 question): *why HDFS should not store thousands of small files*.
  1. Every file, directory and block is an object in **NameNode RAM** (~150 B each). Millions of small files exhaust the heap, and the NameNode is a single point.
  2. A file smaller than a block still costs one block entry and one map task / Spark partition each. That means scheduling overhead, many seeks, and poor throughput.
  3. More RPCs to the NN, slower listing.
  - Fixes: merge them (NiFi **MergeContent**/MergeRecord, Spark `coalesce`), container formats (SequenceFile, Avro, Parquet), HAR archives, compaction jobs.
- Safe mode = NN read-only at start-up, until enough blocks are reported.
- WebHDFS (lecture 20): REST at `http://nn:9870/webhdfs/v1/<path>?op=LISTSTATUS|MKDIRS|CREATE|OPEN|DELETE&user.name=u`. CREATE is 2-step: the NN answers 307 → DataNode URL → PUT the data.
- HDFS vs a local FS: distributed, replicated, large blocks, POSIX-incomplete.

## File formats
| | Row/Col | Schema | Splittable | Use |
|---|---|---|---|---|
| CSV/JSON | row, text | none / implicit | CSV yes (uncompressed) | interchange, human readable |
| **Avro** | row, binary | **embedded JSON schema**, schema evolution | yes | ingestion, streaming, Kafka, write-heavy |
| **Parquet** | **columnar**, binary | embedded | yes | analytics: read only the columns you need, predicate pushdown, compression (dictionary/RLE + snappy) |
| **ORC** | columnar | embedded | yes | Hive-native; indexes, stats, ACID tables in Hive |
| SequenceFile | row, key-value | – | yes | Hadoop internal, packing small files |
- Columnar = values of one column stored together. Good compression; aggregating over few columns reads little. Rows are expensive to write and to update.
- Sizes from lab 4: CSV > Avro > Parquet (`hdfs dfs -du -h`).

## NiFi (lecture 50, lab 4)
- **FlowFile** = *attributes* (key-value metadata: `uuid`, `filename`, `path`, `mime.type`, ...) + *content* (bytes, stored by reference in the content repository).
- **Processor** = a unit of work, with properties, scheduling (timer/cron, concurrent tasks, primary node) and **relationships** (success, failure, matched, ...). Every relationship must be connected or auto-terminated.
- **Connection** = a queue between components, with **back pressure** (object/size thresholds: upstream stops being scheduled), prioritizers and FlowFile expiration.
- **Repositories**: FlowFile repo (state of FlowFiles, WAL), Content repo (the data), Provenance repo (the history of every event: lineage, replay).
- **Controller services**: shared config (Record readers/writers, DB pools). **Record-oriented** processing: one Reader/Writer pair, schema inferred or given (Avro schema), so the format is independent of the logic.
- **Process group** = a sub-flow with input/output ports. **Funnel** merges connections. **Parameter context** `#{x}` holds config in one place. Templates (XML, legacy, removed in 2.0) vs flow definitions (JSON, Registry).
- **Expression Language** `${attr:function()}` is evaluated per FlowFile.
- Guarantees: at-least-once delivery, data provenance, back pressure, prioritization, cluster (zero-master, a primary node runs isolated processors such as GetFile/ListX).
- Why **write-then-rename / Minimum File Age**: GetFile must not read a half-written file. Our generator writes `.tmp` and renames it to `.csv`.
- GetFile vs ListFile+FetchFile: ListX keeps state and doesn't delete, and it scales in a cluster (list on the primary node, fetch distributed).
- NiFi 2.x: Java 21, no templates, no variables, HBase/Hive processors removed.

## Spark
- **Driver** (SparkSession, builds the DAG) + **executors** (run tasks) on a cluster manager (local / YARN / standalone / k8s). `spark-submit` packages the deployment.
- **RDD** = an immutable, partitioned, fault-tolerant (lineage) collection. A **DataFrame** = an RDD of Rows + schema, optimized by **Catalyst** (logical → physical plan, predicate pushdown, column pruning) and **Tungsten** (codegen, off-heap).
- **Lazy evaluation**: *transformations* (select, filter, join, groupBy) only build the plan. *Actions* (count, show, collect, write) trigger a job, which is split into stages at **shuffles** (wide dependencies: groupBy, join, distinct). Narrow = map, filter.
- Partitions = the unit of parallelism. `repartition(n)` does a full shuffle. `coalesce(n)` only merges partitions (cheap), so use it for "write 1 file".
- `cache()` / `persist()` reuse a DF that is used several times.
- Joins: broadcast hash join (small table copied to every executor) vs sort-merge join (shuffle both sides).
- Temp view = a name for a DF in the session catalog, so you can query it with `spark.sql`. Global temp view lives in `global_temp` and spans sessions. `saveAsTable` = a persistent metastore table.
- `input_file_name()` gives the source file of each row, i.e. lineage after merging.
- Spark vs MapReduce: in-memory and a DAG instead of disk between every map/reduce, roughly 10–100× faster for iterative work. Hive on Tez is similar.
- Cleaning justification (README): cast types, because CSV is all strings; dedup on the business key, because ingestion is at-least-once and can re-send; physically impossible values are sensor errors (sentinel codes such as 999, negative concentrations, % > 100); drop nulls in key fields; report counts before and after.

## Hive
- SQL on files in HDFS. **Metastore** (schema, location) + an engine (MR/Tez/Spark). Schema-on-read.
- Managed table: Hive owns the data, and DROP deletes it. External table: only metadata, DROP leaves the files.
- Partitions = subdirectories (`col=val`), so a query skips the rest (pruning). Buckets = hash into N files.
- HiveServer2 + Beeline (JDBC). Hive is good for batch SQL over big data, bad for low-latency single-row access (use HBase for that).

## HBase (lab 5)
- A NoSQL, **wide-column**, sparse, distributed, sorted map: `(row key, column family:qualifier, timestamp) → value (bytes)`. Modeled on Google BigTable and built on HDFS.
- **Row key** = the only index. Rows are sorted lexicographically by key, so get/scan by key or prefix/range is fast, and anything else is a full scan + filter.
  - Avoid **hotspotting**: monotonically increasing keys (a timestamp first) send all writes to one region. Fix it with a salt/hash prefix or by putting a well-spread field first (e.g. `sensor#time`).
- **Column families** are declared at table creation, 1–3 per table. Each one is stored separately (its own Store/HFiles), so group columns that are read together. Qualifiers (columns) are dynamic, created by any put. Cells that are absent cost nothing (sparse).
- **Versions**: each cell keeps N timestamped versions (VERSIONS). A put is an upsert. A delete writes a *tombstone*, removed at major compaction.
- Architecture:
  - **HMaster**: DDL, region assignment, balancing.
  - **RegionServers** serve **regions** (key ranges; they split as they grow).
  - **ZooKeeper**: coordination, location of `hbase:meta`.
  - Write path: **WAL** (durability) → **MemStore** (RAM, sorted) → flush to **HFile** (in HDFS). Compactions: minor merges a few files, major rewrites everything and drops deletes and expired cells.
  - Read path: BlockCache + MemStore + HFiles, with Bloom filters.
- Strong consistency per row (atomic single-row ops). No joins, no secondary indexes (you build an index table yourself, or use Phoenix), no SQL.
- **CAP**: HBase is CP. Cassandra is AP.
- HDFS vs HBase: HDFS is for large sequential scans, write-once files. HBase is for random, real-time read/write of single rows by key, at millisecond latency.
- Access: shell (JRuby), Java API, REST (:8000), **Thrift** (:9090, used by HappyBase), MapReduce/Spark connectors.
- Filters run on the RegionServer, but a value filter still reads every row. Comparators compare bytes, so numbers must be zero-padded.

## Kafka (lecture 70/80, the stream part)
- A distributed commit log. **Topic** → **partitions** (ordered, append-only, offsets) → replicated (leader/followers, ISR). **Producers** choose the partition (by key hash). **Consumer groups**: each partition goes to one consumer in the group, and offsets are committed.
- Retention by time/size, not by consumption, so it can be replayed. It is a buffer between ingestion (NiFi PublishKafka) and the speed layer (Spark Structured Streaming / Flink).
- Delivery semantics: at-most-once / at-least-once / exactly-once (idempotent producer + transactions).
