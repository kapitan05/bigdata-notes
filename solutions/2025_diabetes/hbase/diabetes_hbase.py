"""2025 LeON, Task 3: diabetes_data in HBase.

Prep: hdfs dfs -cat /user/vagrant/data/diabetes/raw/* | head -300 > ~/diab_sample.tsv
Run:  ~/venv/bin/python diabetes_hbase.py ~/diab_sample.tsv 2>&1 | tee hbase_log.txt

Table diabetes_data
  key  <patient>#<yyyyMMddHHmm>#<code>
  cf1  clinical : measurements_type (code + label), measurements (value)
  cf2  technical: file_origin, measurement_timestamp ('yyyy-MM-dd HH:mm')
Only BG codes are glucose -> "lowest glucose" must ignore insulin/event rows.
"""

import sys
from datetime import datetime

import happybase

TABLE = "diabetes_data"
BG = {48, 57, 58, 59, 60, 61, 62, 63, 64}
LABEL = {33: "regular_insulin", 34: "NPH_insulin", 35: "ultralente_insulin",
         48: "bg_unspecified", 57: "bg_unspecified", 58: "bg_pre_breakfast",
         59: "bg_post_breakfast", 60: "bg_pre_lunch", 61: "bg_post_lunch",
         62: "bg_pre_supper", 63: "bg_post_supper", 64: "bg_pre_snack",
         65: "hypoglycemic_symptoms"}
N_ROWS = 20  # >= 4


def b(x: object) -> bytes:
    return str(x).encode()


def section(t: str) -> None:
    print(f"\n{'=' * 15} {t} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


def parse(line: str) -> dict[str, str] | None:
    p = line.rstrip("\n").replace(";", "\t").split("\t")
    try:
        ts = datetime.strptime(f"{p[0]} {p[1]}", "%m-%d-%Y %H:%M")
        code, val = int(p[2]), int(p[3])
    except (ValueError, IndexError):
        return None  # dirty row (0Hi, 06-31-1991, ...)
    if code in BG and not 1 <= val <= 600:
        return None
    src = p[4] if len(p) > 4 else "data-xx"
    return {"patient": src, "ts": ts.strftime("%Y-%m-%d %H:%M"),
            "key_ts": ts.strftime("%Y%m%d%H%M"), "code": str(code), "value": str(val)}


path = sys.argv[1] if len(sys.argv) > 1 else "diab_sample.tsv"
conn = happybase.Connection("localhost", 9090)

section("1 CREATE OR REPLACE")
if TABLE.encode() in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"cf1": dict(), "cf2": dict()})

section("2 LOAD >= 4 ROWS")
t = conn.table(TABLE)
n = 0
with open(path) as f, t.batch() as bt:
    for line in f:
        r = parse(line)
        if r is None:
            continue
        code = int(r["code"])
        bt.put(b(f"{r['patient']}#{r['key_ts']}#{code:02d}"), {
            b"cf1:measurements_type": b(f"{code}:{LABEL.get(code, 'other')}"),
            b"cf1:measurements": b(r["value"]),
            b"cf2:file_origin": b(r["patient"]),
            b"cf2:measurement_timestamp": b(r["ts"]),
        })
        n += 1
        if n >= N_ROWS:
            break
show(list(t.scan()))

section("3 DELETE 2 ROWS WITH LOWEST GLUCOSE")
glucose = []
for k, d in t.scan():
    code = int(d[b"cf1:measurements_type"].split(b":")[0])
    if code in BG:  # only glucose rows!
        glucose.append((int(d[b"cf1:measurements"]), k))
glucose.sort()
print("lowest glucose rows:", [(v, k.decode()) for v, k in glucose[:2]])
for _, k in glucose[:2]:
    t.delete(k)
print("rows left:", sum(1 for _ in t.scan()))

section("4 INSERT 1 NEW + UPDATE 1 EXISTING")
new_key = b"data-99#199001011200#58"
t.put(new_key, {
    b"cf1:measurements_type": b"58:bg_pre_breakfast", b"cf1:measurements": b"105",
    b"cf2:file_origin": b"data-99", b"cf2:measurement_timestamp": b"1990-01-01 12:00",
})
upd_key = glucose[2][1]  # an existing glucose row
t.put(upd_key, {b"cf1:measurements": b"150", b"cf2:file_origin": b"updated_manually"})
show([(new_key, t.row(new_key)), (upd_key, t.row(upd_key))])

section("5 FILTER YEAR 1989-1990")
flt = (
    "SingleColumnValueFilter('cf2','measurement_timestamp',>=,'binary:1989',true,true)"
    " AND "
    "SingleColumnValueFilter('cf2','measurement_timestamp',<,'binary:1991',true,true)"
)
for k, d in t.scan(filter=flt):
    print(f"{k.decode():32} {d[b'cf2:measurement_timestamp'].decode()}  "
          f"{d[b'cf1:measurements_type'].decode():24} value={d[b'cf1:measurements'].decode()}")
conn.close()
print("\nshell check: echo \"scan 'diabetes_data'\" | hbase shell -n")
