"""Dec 2022 sheet 1, Task 3: F1 results (joined) in HBase.

Run: ~/venv/bin/python f1_hbase.py ~/f1_local 2>&1 | tee hbase_log.txt
     (~/f1_local contains results.csv, races.csv, drivers.csv)

Key = <year>#<raceId 4>#<positionOrder 2>
CF r = result (points, position, laps, fastest_lap_speed, fastest_lap_time)
CF d = driver (name, nationality, code)
CF e = event  (race_name, year, date)
Missing source values (\\N) are NOT written -> empty cells (HBase is sparse).
"""

import csv
import sys
from pathlib import Path

import happybase

TABLE = "f1_results"
YEARS = {"2008": 2, "1990": 2}  # year -> rows to take (1990 has no lap speed)
EXPECTED = [b"r:points", b"r:position", b"r:laps", b"r:fastest_lap_speed",
            b"r:fastest_lap_time", b"d:name", b"d:nationality", b"d:code",
            b"e:race_name", b"e:year", b"e:date"]


def b(x: object) -> bytes:
    return str(x).encode()


def section(t: str) -> None:
    print(f"\n{'=' * 15} {t} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


def read(p: Path, enc: str = "utf-8") -> list[dict[str, str]]:
    with open(p, newline="", encoding=enc, errors="replace") as f:
        return list(csv.DictReader(f))


base = Path(sys.argv[1] if len(sys.argv) > 1 else "f1_local")
races = {r["raceId"]: r for r in read(base / "races.csv")}
drivers = {r["driverId"]: r for r in read(base / "drivers.csv", "latin-1")}
results = read(base / "results.csv")

conn = happybase.Connection("localhost", 9090)
section("1 CREATE OR REPLACE")
if TABLE.encode() in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"r": dict(), "d": dict(), "e": dict()})
t = conn.table(TABLE)

section("2 LOAD >= 4 ROWS (joined in Python)")
taken = {y: 0 for y in YEARS}
with t.batch() as bt:
    for r in results:
        race = races[r["raceId"]]
        y = race["year"]
        if y not in YEARS or taken[y] >= YEARS[y]:
            continue
        taken[y] += 1
        drv = drivers[r["driverId"]]
        cells = {
            b"r:points": r["points"], b"r:position": r["position"],
            b"r:laps": r["laps"], b"r:fastest_lap_speed": r.get("fastestLapSpeed", ""),
            b"r:fastest_lap_time": r.get("fastestLapTime", ""),
            b"d:name": f"{drv['forename']} {drv['surname']}",
            b"d:nationality": drv["nationality"], b"d:code": drv.get("code", ""),
            b"e:race_name": race["name"], b"e:year": y, b"e:date": race["date"],
        }
        key = b(f"{y}#{int(r['raceId']):04d}#{int(r['positionOrder']):02d}")
        bt.put(key, {c: b(v) for c, v in cells.items() if v not in ("", "\\N")})
rows = list(t.scan())
show(rows)

section("3 FIND EMPTY CELLS")
missing = {k: [c for c in EXPECTED if c not in d] for k, d in rows}
missing = {k: m for k, m in missing.items() if m}
for k, m in missing.items():
    print(k.decode(), "missing:", [c.decode() for c in m])

section("4 FILL FROM ANOTHER ROW")
updated: list[bytes] = []
for k, cols in missing.items():
    fill = {}
    for c in cols:
        donor = next((d for k2, d in rows if k2 != k and c in d), None)
        if donor is not None:
            fill[c] = donor[c]
    if fill:
        t.put(k, fill)
        updated.append(k)
        print(k.decode(), "<-", {c.decode(): v.decode() for c, v in fill.items()})

section("5 RE-READ ONLY UPDATED ROWS")
show(t.rows(updated))
conn.close()
