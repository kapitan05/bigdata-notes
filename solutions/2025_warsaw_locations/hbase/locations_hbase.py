"""2025 Wrona-1, Task 3: trams in HBase + add column `depot` for line 1.

Prep:  hdfs dfs -cat /user/vagrant/locations/trams_*.csv > ~/trams.csv
Run:   ~/venv/bin/python locations_hbase.py ~/trams.csv 2>&1 | tee hbase_log.txt

Key  = <line>#<vehicle_id>#<time>  -> one line = prefix scan b"1#"
CF v = vehicle (id, line, brigade); p = position (lat, lon, time); i = info (depot)
"""

import csv
import sys

import happybase

TABLE = "trams"
N_PER_LINE = 3  # rows per line to load
LINES = {"1", "4", "15", "17", "33"}  # include line 1 + a few others
TARGET_LINE = "1"
DEPOT = "MOKOTOW"


def b(x: object) -> bytes:
    return str(x).encode()


def section(t: str) -> None:
    print(f"\n{'=' * 15} {t} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


path = sys.argv[1] if len(sys.argv) > 1 else "trams.csv"
conn = happybase.Connection("localhost", 9090)

section("1 CREATE OR REPLACE")
if TABLE.encode() in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"v": dict(), "p": dict(), "i": dict()})
print(conn.tables())

section("2 LOAD SAMPLE ROWS")
t = conn.table(TABLE)
count: dict[str, int] = {}
with open(path, newline="") as f, t.batch() as bt:
    for r in csv.DictReader(f):  # header: id,line,brigade,lat,lon,time
        line = r["line"]
        if line not in LINES or count.get(line, 0) >= N_PER_LINE:
            continue
        count[line] = count.get(line, 0) + 1
        bt.put(
            b(f"{line}#{r['id']}#{r['time']}"),
            {
                b"v:id": b(r["id"]), b"v:line": b(line), b"v:brigade": b(r["brigade"]),
                b"p:lat": b(r["lat"]), b"p:lon": b(r["lon"]), b"p:time": b(r["time"]),
            },
        )
print("loaded per line:", count)
show(list(t.scan()))

section(f"3 LINE {TARGET_LINE} -> add i:depot={DEPOT}")
# prefix "1#" matches line 1 only (not 10, 11...) thanks to the separator
hits = list(t.scan(row_prefix=b(f"{TARGET_LINE}#")))
# equivalent filter way: SingleColumnValueFilter('v','line',=,'binary:1',true,true)
with t.batch() as bt:
    for k, _ in hits:
        bt.put(k, {b"i:depot": b(DEPOT)})
print("updated:", [k.decode() for k, _ in hits])

section("4 READ ONLY UPDATED ROWS")
flt = f"SingleColumnValueFilter('i','depot',=,'binary:{DEPOT}',true,true)"
show(list(t.scan(filter=flt)))
conn.close()
