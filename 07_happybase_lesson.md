# 07 · HappyBase lesson (Python ↔ HBase), with shell equivalents

## 0. Mental model (remember this, everything follows)
```
table = sorted map:  row_key  →  { b"family:qualifier" → value }
                      b"S03#2026-12-05 14:10:27#ev1" → {b"m:pm25": b"77.2", b"d:battery_level": b"017"}
```
- **Everything is bytes** (keys, column names, values) → `b"..."` or `str(x).encode()`; read back with `.decode()`.
- **Families** (`m`, `d`) are fixed at `create_table`. **Qualifiers** (`pm25`, `is_full`, `depot`) are free: a put with a new name = new column.
- Rows are **sorted by key** → key prefix / key range reads are fast; anything else = full scan + filter.
- `put` on an existing key/column = **update** (upsert). No separate "update" command.

## 1. Practice setup (VM)
```bash
hbase-daemon.sh start thrift; ss -ltn | grep :9090      # HappyBase talks to Thrift :9090
~/venv/bin/python                                        # interactive REPL, paste lines below
```

## 2. The calls
| # | Python (HappyBase) | Returns / effect | HBase shell |
|---|---|---|---|
| 1 | `conn = happybase.Connection("localhost", 9090)` | connection; `Connection refused` → Thrift not started | `hbase shell` |
| 2 | `conn.tables()` | `[b'sensor_measurements', ...]` (bytes!) | `list` |
| 3 | `conn.create_table("t", {"m": dict(), "d": dict(max_versions=3)})` | creates; error if exists | `create 't', 'm', {NAME=>'d', VERSIONS=>3}` |
| 4 | `conn.delete_table("t", disable=True)` | drops (disable first is required) | `disable 't'` + `drop 't'` |
| 5 | `t = conn.table("t")` | handle (no network call) | – |
| 6 | `t.put(b"k1", {b"m:pm25": b"42.0", b"d:battery_level": b"055"})` | insert or update cells | `put 't','k1','m:pm25','42.0'` (one cell per command) |
| 7 | `with t.batch() as bt: bt.put(k, data)` | many puts, sent together at end of `with` | (script of puts) |
| 8 | `t.row(b"k1")` / `t.row(b"k1", columns=[b"m:pm25"])` | `{b'm:pm25': b'42.0', ...}`; **`{}` if no row** | `get 't','k1'` / `get 't','k1','m:pm25'` |
| 9 | `t.rows([b"k1", b"k2"])` | `[(b'k1', {...}), (b'k2', {...})]` | `get` ×N |
| 10 | `list(t.scan())`, `t.scan(limit=2)`, `t.scan(columns=[b"d:battery_level"])` | generator of `(key, dict)` in key order | `scan 't'`, `{LIMIT=>2}`, `{COLUMNS=>['d:battery_level']}` |
| 11 | `t.scan(row_prefix=b"S03#")` | rows whose key starts with `S03#` | `scan 't', {ROWPREFIXFILTER=>'S03#'}` |
| 12 | `t.scan(row_start=b"S03", row_stop=b"S06")` | keys in `[S03, S06)` – stop **exclusive** | `scan 't', {STARTROW=>'S03', STOPROW=>'S06'}` |
| 13 | `t.scan(filter="SingleColumnValueFilter('d','battery_level',<,'binary:020',true,true)")` | rows where column < value | `scan 't', {FILTER=>"SingleColumnValueFilter(...)"}` |
| 14 | `t.delete(b"k1")` / `t.delete(b"k1", columns=[b"m:pm25"])` | delete row / one cell | `deleteall 't','k1'` / `delete 't','k1','m:pm25'` |
| 15 | `conn.close()` | end | `exit` |

## 3. The filter string, piece by piece
```
SingleColumnValueFilter('d', 'battery_level', <, 'binary:020', true, true)
                         │         │          │        │         │     └ latestVersionOnly: compare newest version only
                         │         │          │        │         └ filterIfMissing: drop rows WITHOUT this column
                         │         │          │        └ comparator: binary = byte-wise compare with "020"
                         │         │          └ operator: = != < <= > >=
                         family    qualifier
```
- Byte-wise ⇒ `"9" > "20"` (first char 9 > 2) → **zero-pad numbers when writing** (`f"{n:03d}"` → `009`, `020`).
- Combine: `"... AND ..."` / `"... OR ..."` (year range 1989–1990 in `2025_diabetes`).
- Others: `PrefixFilter('S03')`, `ValueFilter(=,'binary:Wola')`, `SingleColumnValueFilter('d','district',=,'binary:Wola',true,true)`, `substring:` comparator = contains (`'substring:Wol'`).

## 4. Our helpers (every script has them)
```python
def b(x: object) -> bytes:          # anything -> bytes
    return str(x).encode()

def show(rows):                     # pretty print (key, dict) list -> goes to the log
    for k, d in rows:
        print(k.decode(), "|", "  ".join(f"{c.decode()}={v.decode()}" for c, v in sorted(d.items())))
    print(f"-> {len(rows)} row(s)")
```

## 5. Sheet phrase → pattern (copy these)
```python
# "utworzyć lub zastąpić tabelę"
if T.encode() in conn.tables():
    conn.delete_table(T, disable=True)
conn.create_table(T, {"m": dict(), "d": dict()})

# "zaktualizować 2 kolumny w wierszu"
t.put(key, {b"m:pm25": b"10.0", b"d:district": b"Wola"})

# "dodać kolumnę X do wierszy spełniających warunek" + "odczytać tylko zaktualizowane"
upd = []
for k, d in t.scan():
    if float(d[b"m:pm25"]) > 100:
        t.put(k, {b"d:smog": b"TRUE"}); upd.append(k)
show(t.rows(upd))                      # or scan(filter=...'d','smog',=,'binary:TRUE'...)

# "usunąć 2 wiersze z najniższą wartością"
vals = sorted((float(d[b"m:pm25"]), k) for k, d in t.scan(columns=[b"m:pm25"]))
for _, k in vals[:2]:
    t.delete(k)

# "nowy rekord na podstawie istniejącego"
src_key, src = next(t.scan(limit=1))
new = dict(src); new[b"m:pm25"] = b"55.5"
t.put(src_key.split(b"#")[0] + b"#2026-12-07 20:00:00#new", new)

# "odczytać dane wybranego czujnika / miesiąca"
show(list(t.scan(row_prefix=b"S03#")))
```

## 6. Exercises (do in the REPL on table `sensor_measurements`; answers below)
1. Print how many rows the table has.
2. Print only `m:pm25` of all rows of sensor S03.
3. Rows of district `Wola` (filter).
4. Set battery of one row to `005` and show the row before/after.
5. Delete that row, prove `row()` returns `{}`.
6. Do 2 and 3 in the shell.

Answers:
```python
1. sum(1 for _ in t.scan())
2. for k, d in t.scan(row_prefix=b"S03#", columns=[b"m:pm25"]): print(k, d)
3. list(t.scan(filter="SingleColumnValueFilter('d','district',=,'binary:Wola',true,true)"))
4. k = next(t.scan(limit=1))[0]; print(t.row(k)); t.put(k, {b"d:battery_level": b"005"}); print(t.row(k))
5. t.delete(k); print(t.row(k))   # {}
6. scan 'sensor_measurements', {ROWPREFIXFILTER=>'S03#', COLUMNS=>['m:pm25']}
   scan 'sensor_measurements', {FILTER=>"SingleColumnValueFilter('d','district',=,'binary:Wola',true,true)"}
```
(After exercises re-run `sensors_hbase.py` to restore the table – it recreates it.)

## 7. Gotchas
- Forgot `b` → `TypeError`/nothing found: keys and columns must be bytes.
- `t.scan()` is lazy → wrap in `list(...)` to print/count twice.
- `row()` of missing key = `{}`, not an error.
- Filter on number without zero-padding → wrong rows.
- Row prefix `b"S1"` also matches `S10…S19` → always include separator `b"S1#"`.
- Change families after creation = recreate table (create-or-replace pattern).
