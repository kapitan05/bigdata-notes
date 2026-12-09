import csv
import sys
from datetime import datetime

import happybase

TABLE = "sensor_measurements"
N_ROWS = 12
LOW_BATTERY = 20


def b(x):
    return str(x).encode()


def show(rows):
    for key, data in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(data.items()))
        print(key.decode(), "|", cols)
    print("->", len(rows), "rows")


def is_valid(r):
    try:
        return (-40 <= float(r["temperature"]) <= 60
                and 0 <= float(r["humidity"]) <= 100
                and float(r["pm25"]) >= 0
                and 0 <= int(r["battery_level"]) <= 100)
    except ValueError:
        return False


src = sys.argv[1] if len(sys.argv) > 1 else "sensors_sample.csv"
conn = happybase.Connection("localhost", 9090)

print("\n=== K3-2 create or replace table ===")
if b(TABLE) in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"m": dict(max_versions=3), "d": dict()})
print(conn.tables())
table = conn.table(TABLE)

print("\n=== K3-3 insert valid rows ===")
with open(src, newline="") as f:
    rows = [r for r in csv.DictReader(f) if is_valid(r)]
low = [r for r in rows if int(r["battery_level"]) < LOW_BATTERY][:N_ROWS // 2]
rest = [r for r in rows if r not in low][:N_ROWS - len(low)]
with table.batch() as bt:
    for r in low + rest:
        bt.put(b(f"{r['sensor_id']}#{r['timestamp']}#{r['event_id']}"), {
            b"m:temperature": b(r["temperature"]),
            b"m:humidity": b(r["humidity"]),
            b"m:pm25": b(r["pm25"]),
            b"d:district": b(r["district"]),
            b"d:battery_level": b(f"{int(r['battery_level']):03d}"),
            b"d:event_id": b(r["event_id"]),
            b"d:timestamp": b(r["timestamp"]),
        })
print("inserted:", len(low + rest))

print("\n=== K3-4 full table ===")
show(list(table.scan()))

print(f"\n=== K3-4 battery_level < {LOW_BATTERY} ===")
flt = f"SingleColumnValueFilter('d','battery_level',<,'binary:{LOW_BATTERY:03d}',true,true)"
low_rows = list(table.scan(filter=flt))
show(low_rows)

print("\n=== K3-5 new measurement from existing row ===")
base_key, base = low_rows[0]
sensor = base_key.decode().split("#")[0]
now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
new = dict(base)
new[b"d:timestamp"] = b(now)
new[b"d:event_id"] = base[b"d:event_id"] + b"-new"
new[b"m:pm25"] = b(round(float(base[b"m:pm25"]) * 1.1, 1))
new[b"d:battery_level"] = b(f"{max(int(base[b'd:battery_level']) - 1, 0):03d}")
new_key = b(f"{sensor}#{now}#") + new[b"d:event_id"]
table.put(new_key, new)
print("based on:", base_key.decode())
show([(new_key, table.row(new_key))])

print(f"\n=== K3-6 all rows of sensor {sensor} ===")
show(list(table.scan(row_prefix=b(sensor + "#"))))
conn.close()
