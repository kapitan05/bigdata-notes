"""Jan 2024 retake, Task 3: WiFi hotspots in HBase.

Run: ~/venv/bin/python wifi_hbase.py ~/in_wifi/WIFI.csv 2>&1 | tee hbase_log.txt

Key = <BORO>#<OBJECTID zero-padded 7>   e.g. BK#0010321
  -> sorted by borough, then id -> key-range scan = row_start/row_stop
CF id       : name, ssid, provider, type
CF location : lat, lon, address, city
CF admin    : activated, coundist, bin
"""

import csv
import sys

import happybase

TABLE = "wifi_hotspots"
N_ROWS = 10


def b(x: object) -> bytes:
    return str(x).encode()


def section(t: str) -> None:
    print(f"\n{'=' * 15} {t} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


path = sys.argv[1] if len(sys.argv) > 1 else "WIFI.csv"
conn = happybase.Connection("localhost", 9090)

section("1 CREATE OR REPLACE")
if TABLE.encode() in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"id": dict(), "location": dict(), "admin": dict()})

section("2 LOAD")
t = conn.table(TABLE)
keys: list[bytes] = []
with open(path, newline="", encoding="utf-8", errors="replace") as f, t.batch() as bt:
    for i, r in enumerate(csv.DictReader(f)):
        if i >= N_ROWS:
            break
        k = b(f"{r['BORO']}#{int(r['OBJECTID']):07d}")
        keys.append(k)
        bt.put(k, {
            b"id:name": b(r["NAME"]), b"id:ssid": b(r["SSID"]),
            b"id:provider": b(r["PROVIDER"]), b"id:type": b(r["TYPE"]),
            b"location:lat": b(r["LAT"]), b"location:lon": b(r["LON"]),
            b"location:address": b(r["LOCATION"]), b"location:city": b(r["CITY"]),
            b"admin:activated": b(r["ACTIVATED"]), b"admin:coundist": b(r["COUNDIST"]),
            b"admin:bin": b(r["BIN"]),
        })
keys.sort()
print("keys:", [k.decode() for k in keys])

section("3 KEY RANGE SCAN")
start, stop = keys[1], keys[4]  # [start, stop) - stop is exclusive
print(f"range [{start.decode()}, {stop.decode()})")
show(list(t.scan(row_start=start, row_stop=stop)))

section("4 UPDATE 2 COLUMNS")
k = keys[0]
print("before:", t.row(k, columns=[b"id:ssid", b"location:city"]))
t.put(k, {b"id:ssid": b"MINI-PW Free WiFi", b"location:city": b"Warszawa"})
print("after: ", t.row(k, columns=[b"id:ssid", b"location:city"]))

section("5 WHOLE TABLE")
show(list(t.scan()))
conn.close()
