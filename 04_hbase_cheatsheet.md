# 04 · HBase 2.6 cheat sheet (shell + HappyBase)

Master UI: http://vlNN:16010 · Thrift :9090 · REST :8000 · started by `sudo bigdata-start`.

## Shell (`hbase shell`; script: `hbase shell -n file.hb`, last line `exit`)
```ruby
list
create 't', 'cf1', 'cf2'                                  # families are fixed at creation
create 't', {NAME => 'm', VERSIONS => 3}, {NAME => 'd'}
describe 't'      exists 't'      count 't'
disable 't'; drop 't'                                     # "zastąpienie istniejącej tabeli"
truncate 't'                                              # = disable + drop + create (empty)
alter 't', NAME => 'cf3'                                  # add a family
alter 't', 'delete' => 'cf3'

put 't', 'row1', 'cf1:col', 'value'                       # insert = update (upsert)
get 't', 'row1'
get 't', 'row1', {COLUMN => 'cf1:col', VERSIONS => 3}
delete 't', 'row1', 'cf1:col'                             # one cell
deleteall 't', 'row1'                                     # whole row
incr 't', 'row1', 'cf1:cnt', 1

scan 't'
scan 't', {LIMIT => 5}
scan 't', {COLUMNS => ['cf1:a', 'cf2']}
scan 't', {ROWPREFIXFILTER => 'S07#'}
scan 't', {STARTROW => '20210101', STOPROW => '20210201'}        # STOPROW exclusive
scan 't', {FILTER => "SingleColumnValueFilter('cf','col', =, 'binary:val', true, true)"}
scan 't', {FILTER => "SingleColumnValueFilter('d','battery_level', <, 'binary:020', true, true)"}
scan 't', {FILTER => "ValueFilter(=, 'substring:Mokotow')"}
scan 't', {FILTER => "PrefixFilter('S07') AND ColumnPrefixFilter('temp')"}
scan 't', {FILTER => "RowFilter(=, 'regexstring:^S0[1-3]#')"}
scan 't', {FILTER => "QualifierFilter(=, 'binary:depot')"}       # rows that HAVE column depot
scan 't', {COLUMNS => 'cf:col', FILTER => "ValueFilter(=, 'binaryprefix:acen')"}
scan 't', {TIMERANGE => [1700000000000, 1800000000000]}
```
- Comparators: `binary:` (bytes, lexicographic), `binaryprefix:`, `substring:`, `regexstring:`.
- The last two args of SingleColumnValueFilter are `filterIfMissing` and `latestVersionOnly`. Use `true, true`, otherwise rows that don't have the column also pass.
- **Comparisons are lexicographic on bytes**: `'9' > '10'`. Zero-pad numbers (`009`) or filter on the client side.
- Loading many rows: generate a `.hb` file with `put` lines from bash/awk (lab 5), or use ImportTsv:
```bash
awk -F, 'NR>1{print "put \x27t\x27, \x27"$2"#"$1"\x27, \x27m:pm25\x27, \x27"$7"\x27"} END{print "exit"}' x.csv > load.hb
hbase shell -n load.hb
```

## HappyBase (Python, via Thrift)
```bash
hbase-daemon.sh start thrift            # port 9090 (UI 9095)
python3 -m venv ~/venv && ~/venv/bin/pip install happybase   # offline: --no-index --find-links wheels/
```
```python
import happybase
conn = happybase.Connection("localhost", port=9090)
conn.tables()                                         # [b'wifi', ...]
if b"t" in conn.tables():
    conn.delete_table("t", disable=True)              # replace
conn.create_table("t", {"m": dict(max_versions=3), "d": dict()})
t = conn.table("t")

t.put(b"row1", {b"m:temp": b"21.5", b"d:district": b"Wola"})   # bytes everywhere
with t.batch(batch_size=100) as b:                    # bulk insert
    b.put(b"row2", {b"m:temp": b"19.0"})
t.row(b"row1")                                         # dict {b'm:temp': b'21.5', ...}
t.rows([b"row1", b"row2"])
t.cells(b"row1", b"m:temp", versions=3)
t.delete(b"row1")                                      # whole row
t.delete(b"row1", columns=[b"m:temp"])                 # one cell

for k, d in t.scan(): ...                              # whole table
t.scan(row_prefix=b"S07#")
t.scan(row_start=b"20210101", row_stop=b"20210201")
t.scan(columns=[b"m:temp"], limit=10)
t.scan(filter=b"SingleColumnValueFilter('d','district',=,'binary:Wola',true,true)")
conn.close()
```
Typical task operations:
- **Delete the 2 rows with the lowest X**: `rows = list(t.scan())`, then `sorted(rows, key=lambda r: float(r[1][b"m:x"]))[:2]`, then `t.delete(k)` for each.
- **Add a column to matching rows** (depot=MOKOTOW for line 1; is_full=TRUE): scan with a filter, then `t.put(k, {b"info:depot": b"MOKOTOW"})` for each. Re-read only those rows with `QualifierFilter(=,'binary:depot')` or with `t.rows(updated_keys)`.
- **Fill an empty cell from another row**: `t.put(k_missing, {col: t.row(k_other)[col]})`.
- **Duplicate a row with today's date**: `d = t.row(k)`, modify it, then `t.put(new_key, d)`.

## Java (only if forced): lab 5 has the Maven project. Remember `HBaseConfiguration.create()`, `ConnectionFactory.createConnection(conf)`, `Admin`, `TableDescriptorBuilder`, `ColumnFamilyDescriptorBuilder.of("cf")`, `Put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(q), Bytes.toBytes(v))`, `Scan.setRowPrefixFilter`, `ResultScanner`.

## Troubleshooting
- `PleaseHoldException: Master is initializing` → wait 1–2 min.
- Connection refused on :2181 → ZooKeeper is down → `sudo bigdata-start`.
- HappyBase `TTransportException` → the Thrift server is not started.
- Master won't start → HDFS is in safe mode (`hdfs dfsadmin -safemode get`). Last resort: `hdfs dfs -mv /hbase/WALs /hbase/WALs.old`.
