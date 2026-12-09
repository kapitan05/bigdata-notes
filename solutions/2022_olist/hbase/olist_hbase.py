"""Dec 2022 sheet 3, Task 3: Olist order items in HBase.

Prep: hdfs dfs -cat '/user/vagrant/olist/*order_items*' | head -400 > ~/items.csv
Run:  ~/venv/bin/python olist_hbase.py ~/items.csv 2>&1 | tee hbase_log.txt

Key  = <order_id>#<order_item_id 2>   -> items of one order are adjacent
CF o = order (order_id, item, shipping_limit_date)
CF p = product/seller (product_id, seller_id)
CF m = money (price, freight_value)
Load: 4 single-item orders + 2 multi-item orders (duplicates for step 5).
"""

import csv
import sys
from collections import Counter

import happybase

TABLE = "olist_orders"
N_SINGLE, N_MULTI = 4, 2


def b(x: object) -> bytes:
    return str(x).encode()


def section(t: str) -> None:
    print(f"\n{'=' * 15} {t} {'=' * 15}", flush=True)


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


def cells(r: dict[str, str]) -> dict[bytes, bytes]:
    return {
        b"o:order_id": b(r["order_id"]), b"o:item": b(r["order_item_id"]),
        b"o:shipping_limit_date": b(r["shipping_limit_date"]),
        b"p:product_id": b(r["product_id"]), b"p:seller_id": b(r["seller_id"]),
        b"m:price": b(r["price"]), b"m:freight_value": b(r["freight_value"]),
    }


path = sys.argv[1] if len(sys.argv) > 1 else "items.csv"
with open(path, newline="") as f:
    all_rows = list(csv.DictReader(f))
per_order = Counter(r["order_id"] for r in all_rows)
multi = [o for o, n in per_order.items() if n >= 2][:N_MULTI]
single = [o for o, n in per_order.items() if n == 1][:N_SINGLE]
chosen = [r for r in all_rows if r["order_id"] in set(multi) | set(single)]

conn = happybase.Connection("localhost", 9090)
section("1 CREATE OR REPLACE")
if TABLE.encode() in conn.tables():
    conn.delete_table(TABLE, disable=True)
conn.create_table(TABLE, {"o": dict(), "p": dict(), "m": dict()})
t = conn.table(TABLE)

section("2 LOAD")
with t.batch() as bt:
    for r in chosen:
        bt.put(b(f"{r['order_id']}#{int(r['order_item_id']):02d}"), cells(r))
show(list(t.scan()))

section("3 DELETE 2 OLDEST shipping_limit_date")
by_date = sorted(
    (d[b"o:shipping_limit_date"], k, d) for k, d in t.scan()
)
oldest = by_date[:2]
for dt, k, _ in oldest:
    print("delete", k.decode(), dt.decode())
    t.delete(k)
print("rows left:", sum(1 for _ in t.scan()))

section("4 INSERT 1 NEW + UPDATE 1 (values from deleted rows)")
_, old_key, old = oldest[0]
new_key = old_key.split(b"#")[0] + b"#99"  # re-issued item of the deleted order
new_cells = dict(old)
new_cells[b"o:item"] = b"99"
new_cells[b"o:shipping_limit_date"] = b"2018-12-31 23:59:59"
t.put(new_key, new_cells)
upd_key = by_date[2][1]  # oldest remaining row
t.put(upd_key, {b"m:freight_value": oldest[1][2][b"m:freight_value"]})
show([(new_key, t.row(new_key)), (upd_key, t.row(upd_key))])

section("5 ONLY DUPLICATE ORDERS (>= 2 rows with same order_id)")
cnt = Counter(k.split(b"#")[0] for k, _ in t.scan(columns=[b"o:order_id"]))
dups = [o for o, n in cnt.items() if n >= 2]
print("duplicate orders:", [o.decode() for o in dups])
for o in dups:
    show(list(t.scan(row_prefix=o + b"#")))
conn.close()
