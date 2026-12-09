"""2025 Wrona-2, Task 3: stations in HBase, add is_full where bikes > docks.

Run:  ~/venv/bin/python nextbike_hbase.py ~/bike/nextbike.csv 2>&1 | tee hbase_log.txt

Key  = <station_id>#<last_reported>   (all snapshots of one station together)
CF s = station (id, installed/renting/returning flags, later is_full)
CF a = availability (bikes, docks, types, last_reported)
Two-column comparison (bikes > docks) cannot be done by one HBase filter ->
scan, compare in Python, put s:is_full=TRUE, then read with a value filter.
"""

import csv
import sys

import happybase

TABLE = "bike_stations"
N_ROWS = 40  # sample rows (>= 4)


def b(x: object) -> bytes:
    return str(x).encode()


def section(t: str) -> None:
    print(f"\n{'=' * 15} {t} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


path = sys.argv[1] if len(sys.argv) > 1 else "nextbike.csv"
conn = happybase.Connection("localhost", 9090)

section("1 CREATE OR REPLACE")
if TABLE.encode() in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"s": dict(), "a": dict()})

section("2 LOAD SAMPLE")
t = conn.table(TABLE)
with open(path, newline="") as f, t.batch() as bt:
    for i, r in enumerate(csv.DictReader(f, delimiter=";")):
        if i >= N_ROWS:
            break
        bt.put(
            b(f"{r['station_id']}#{r['last_reported']}"),
            {
                b"s:id": b(r["station_id"]),
                b"s:is_installed": b(r["is_installed"]),
                b"s:is_renting": b(r["is_renting"]),
                b"s:is_returning": b(r["is_returning"]),
                b"a:bikes": b(r["num_vehicles_available"]),
                b"a:docks": b(r["num_docks_available"]),
                b"a:types": b(r["num_vehicle_types_available"]),
                b"a:last_reported": b(r["last_reported"]),
            },
        )
show(list(t.scan(limit=5)))
print("total rows:", sum(1 for _ in t.scan()))

section("3 bikes > docks -> s:is_full = TRUE")
updated = []
with t.batch() as bt:
    for k, d in t.scan(columns=[b"a:bikes", b"a:docks"]):
        if int(d[b"a:bikes"]) > int(d[b"a:docks"]):
            bt.put(k, {b"s:is_full": b"TRUE"})
            updated.append(k)
print("updated keys:", [k.decode() for k in updated])

section("4 READ ONLY UPDATED")
flt = "SingleColumnValueFilter('s','is_full',=,'binary:TRUE',true,true)"
show(list(t.scan(filter=flt)))
conn.close()
