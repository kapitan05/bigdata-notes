"""DeliveryCenter HBase task (2023-24 / 2024-25 variant; others in comments).

  (a) table for denormalized orders (joined data from Spark step 4)
  (b) >= 4 rows (not all columns needed)
  (c) read orders created in a chosen month
  (d) set order amount to 0 in one row + duplicate the row with today's date
  (e) read whole table at the end

Row key = <yyyymmdd>#<order_id>  -> month query = prefix scan "202104"
CFs: o = order (status, amount, fees, created), s = store (name, segment, hub),
     c = channel (name, type)

Run: ~/venv/bin/python delivery_hbase.py 2>&1 | tee hbase_log.txt
(rows below are copied from orders.csv/stores.csv/channels.csv – edit freely)
"""

from datetime import datetime

import happybase

TABLE = "orders_dn"
MONTH_PREFIX = "202101"  # (c)

ROWS: list[dict[str, str]] = [
    # order_id, created, status, amount, delivery_fee, delivery_cost, store, segment, channel, type
    dict(order_id="68405119", created="2021-01-01 00:01:36", status="CANCELED",
         amount="62.7", fee="0", cost="", store_id="3512", store="GOI SIPIMUSU",
         segment="FOOD", channel_id="5", channel="FOOD PLACE", ctype="MARKETPLACE"),
    dict(order_id="68405123", created="2021-01-01 00:04:26", status="CANCELED",
         amount="62.7", fee="0", cost="", store_id="3512", store="GOI SIPIMUSU",
         segment="FOOD", channel_id="5", channel="FOOD PLACE", ctype="MARKETPLACE"),
    dict(order_id="68412721", created="2021-01-01 14:12:11", status="FINISHED",
         amount="195.05", fee="11.9", cost="10.93", store_id="631", store="IUMPICA",
         segment="FOOD", channel_id="5", channel="FOOD PLACE", ctype="MARKETPLACE"),
    dict(order_id="87332240", created="2021-04-01 00:00:12", status="FINISHED",
         amount="184.9", fee="11.9", cost="7", store_id="321", store="IUMPICA",
         segment="FOOD", channel_id="5", channel="FOOD PLACE", ctype="MARKETPLACE"),
    dict(order_id="87332302", created="2021-04-01 00:00:22", status="FINISHED",
         amount="46.9", fee="11.9", cost="5", store_id="707", store="IUMPICA",
         segment="FOOD", channel_id="5", channel="FOOD PLACE", ctype="MARKETPLACE"),
]


def b(x: object) -> bytes:
    return str(x).encode()


def show(rows: list[tuple[bytes, dict[bytes, bytes]]]) -> None:
    for k, d in rows:
        cols = "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items()))
        print(k.decode(), "|", cols)
    print(f"-> {len(rows)} row(s)")


def key(created: str, order_id: str) -> bytes:
    return b(created[:10].replace("-", "") + "#" + order_id)


def cells(r: dict[str, str]) -> dict[bytes, bytes]:
    out = {
        b"o:order_id": r["order_id"], b"o:status": r["status"], b"o:amount": r["amount"],
        b"o:delivery_fee": r["fee"], b"o:delivery_cost": r["cost"], b"o:created": r["created"],
        b"s:store_id": r["store_id"], b"s:name": r["store"], b"s:segment": r["segment"],
        b"c:channel_id": r["channel_id"], b"c:name": r["channel"], b"c:type": r["ctype"],
    }
    return {k: b(v) for k, v in out.items() if v != ""}  # (b) empty cells are simply not stored


def main() -> None:
    conn = happybase.Connection("localhost", port=9090)
    print("\n=== (a) create or replace")
    if b(TABLE) in conn.tables():
        conn.delete_table(TABLE, disable=True)
    conn.create_table(TABLE, {"o": dict(), "s": dict(), "c": dict()})
    t = conn.table(TABLE)

    print("\n=== (b) insert")
    with t.batch() as bt:
        for r in ROWS:
            bt.put(key(r["created"], r["order_id"]), cells(r))
    show(list(t.scan()))

    print(f"\n=== (c) orders created in month {MONTH_PREFIX}")
    show(list(t.scan(row_prefix=b(MONTH_PREFIX))))
    # alternative (time window): t.scan(row_start=b"20210101", row_stop=b"20210102")

    print("\n=== (d) zero the amount of one order + duplicate with today's date")
    src_key = key(ROWS[2]["created"], ROWS[2]["order_id"])
    src = t.row(src_key)
    t.put(src_key, {b"o:amount": b"0"})
    now = datetime.now()
    dup = dict(src)
    dup[b"o:created"] = b(now.strftime("%Y-%m-%d %H:%M:%S"))
    dup[b"o:duplicate_of"] = src_key
    dup_key = b(now.strftime("%Y%m%d") + "#" + ROWS[2]["order_id"] + "-dup")
    t.put(dup_key, dup)
    # 2023 variant "split -10%": original amount*0.9, duplicate amount*0.1
    show([(src_key, t.row(src_key)), (dup_key, t.row(dup_key))])

    print("\n=== (e) whole table")
    show(list(t.scan()))
    print("\n=== only duplicates (2023 variant)")
    show(list(t.scan(filter=b"SingleColumnValueFilter('o','duplicate_of',!=,'binary:',true,true)")))
    conn.close()


if __name__ == "__main__":
    main()
