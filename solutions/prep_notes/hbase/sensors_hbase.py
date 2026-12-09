"""Zadanie 3 (2026-27): HBase via HappyBase (Thrift :9090).

Prereq on VM:
    hbase-daemon.sh start thrift          # once
    hdfs dfs -cat /user/vagrant/sensors/raw/*.csv | head -200 > ~/sensors_sample.csv
Run:
    ~/venv/bin/python sensors_hbase.py ~/sensors_sample.csv 2>&1 | tee hbase_log.txt

Design (K3-1):
  table      sensor_measurements
  row key    <sensor_id>#<yyyy-MM-dd HH:mm:ss>#<event_id>
             -> all rows of one sensor are contiguous, sorted by time
             -> "read one sensor" = cheap prefix scan (row_prefix=b"S07#")
  family m   measurements: temperature, humidity, pm25
  family d   device/technical: district, battery_level, event_id, timestamp,
             file_origin
  battery_level stored zero-padded ("007") so the byte-wise (lexicographic)
  comparison of SingleColumnValueFilter works like a numeric one.
"""

import csv
import sys
from datetime import datetime

import happybase

HOST, PORT = "localhost", 9090
TABLE = "sensor_measurements"
FAMILIES = {"m": dict(max_versions=3), "d": dict(max_versions=1)}
N_ROWS = 12  # >= 4 required
LOW_BATTERY = 20  # K3-4 threshold (%)


def b(x: object) -> bytes:
    return str(x).encode()


def s(x: bytes) -> str:
    return x.decode()


def section(title: str) -> None:
    print(f"\n{'=' * 15} {title} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    """Readable print: key | col=value ..."""
    for key, data in rows:
        cols = "  ".join(f"{s(c)}={s(v)}" for c, v in sorted(data.items()))
        print(f"{s(key)} | {cols}")
    print(f"-> {len(rows)} row(s)")


def is_valid(r: dict[str, str]) -> bool:
    """Same cleaning rules as in Spark (task 2)."""
    try:
        return (
            -40 <= float(r["temperature"]) <= 60
            and 0 <= float(r["humidity"]) <= 100
            and float(r["pm25"]) >= 0
            and 0 <= int(r["battery_level"]) <= 100
        )
    except (ValueError, KeyError):
        return False


def to_cells(r: dict[str, str], origin: str) -> dict[bytes, bytes]:
    return {
        b"m:temperature": b(r["temperature"]),
        b"m:humidity": b(r["humidity"]),
        b"m:pm25": b(r["pm25"]),
        b"d:district": b(r["district"]),
        b"d:battery_level": b(f"{int(r['battery_level']):03d}"),
        b"d:event_id": b(r["event_id"]),
        b"d:timestamp": b(r["timestamp"]),
        b"d:file_origin": b(origin),
    }


def row_key(sensor: str, ts: str, event_id: str) -> bytes:
    return b(f"{sensor}#{ts}#{event_id}")


def main() -> None:
    src = sys.argv[1] if len(sys.argv) > 1 else "sensors_sample.csv"
    conn = happybase.Connection(HOST, port=PORT)
    conn.open()

    # K3-2 create or replace ---------------------------------------------------
    section("K3-2 CREATE OR REPLACE TABLE")
    if b(TABLE) in conn.tables():
        print(f"table {TABLE} exists -> disable + delete")
        conn.delete_table(TABLE, disable=True)
    conn.create_table(TABLE, FAMILIES)
    print("tables:", [s(t) for t in conn.tables()])
    table = conn.table(TABLE)

    # K3-3 insert >= 4 valid records -------------------------------------------
    section(f"K3-3 INSERT {N_ROWS} VALID ROWS from {src}")
    with open(src, newline="", encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if is_valid(r)]
    # make sure some low-battery rows are present so K3-4 returns something
    low = [r for r in rows if int(r["battery_level"]) < LOW_BATTERY][: N_ROWS // 2]
    rest = [r for r in rows if r not in low][: N_ROWS - len(low)]
    with table.batch() as bt:
        for r in low + rest:
            bt.put(row_key(r["sensor_id"], r["timestamp"], r["event_id"]),
                   to_cells(r, src))
    print("inserted:", len(low + rest))

    # K3-4 read whole table + filter by battery level -------------------------
    section("K3-4a FULL SCAN")
    show(list(table.scan()))

    section(f"K3-4b FILTER battery_level < {LOW_BATTERY}")
    flt = (
        f"SingleColumnValueFilter('d', 'battery_level', <, "
        f"'binary:{LOW_BATTERY:03d}', true, true)"
    )
    print("filter:", flt)
    low_rows = list(table.scan(filter=b(flt)))
    show(low_rows)

    # K3-5 new measurement based on existing record ---------------------------
    section("K3-5 NEW MEASUREMENT FROM EXISTING ROW")
    base_key, base = low_rows[0] if low_rows else next(table.scan(limit=1))
    sensor = s(base_key).split("#")[0]
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    new_event = s(base[b"d:event_id"]) + "-new"
    new = dict(base)  # copy all cells, then modify
    new[b"d:timestamp"] = b(now)
    new[b"d:event_id"] = b(new_event)
    new[b"m:pm25"] = b(round(float(s(base[b"m:pm25"])) * 1.1, 1))  # +10 %
    new[b"d:battery_level"] = b(f"{max(int(s(base[b'd:battery_level'])) - 1, 0):03d}")
    new[b"d:file_origin"] = b"derived_by_hbase_app"
    new_key = row_key(sensor, now, new_event)
    table.put(new_key, new)
    print("based on :", s(base_key))
    print("new row  :", s(new_key))
    show([(new_key, table.row(new_key))])

    # K3-6 re-read data of the selected sensor ---------------------------------
    section(f"K3-6 ALL ROWS OF SENSOR {sensor} (row_prefix)")
    show(list(table.scan(row_prefix=b(sensor + "#"))))

    conn.close()


if __name__ == "__main__":
    main()
