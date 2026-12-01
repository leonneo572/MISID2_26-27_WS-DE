"""
Connect to a local HBase 2.5.x (Thrift gateway), insert data, read it back with pandas.

Prerequisites
  pip install happybase pandas
  # start the Thrift1 server in a separate terminal (default port 9090):
  $HBASE_HOME/bin/hbase thrift start
  # (HBase itself must be running: $HBASE_HOME/bin/start-hbase.sh)
"""
import happybase
import pandas as pd

# If you started Thrift with "-framed" or "-compact", change these to match:
#   transport="framed", protocol="compact"
# for transport in ("buffered", "framed"):
#     for protocol in ("binary", "compact"):
#         try:
#             c = happybase.Connection("127.0.0.1", port=9090, transport=transport, protocol=protocol)
#             c.open()
#             print("OK ->", transport, protocol, c.tables())
#             c.close()
#         except Exception as e:
#             print("fail", transport, protocol, type(e).__name__)

HOST, PORT = "127.0.0.1", 9090
TABLE = "users"
FAMILIES = {"info": dict(max_versions=3), "stats": dict(max_versions=1)}



conn = happybase.Connection(HOST, port=PORT, transport="buffered", protocol="binary")
conn.open()
print("Connected. Existing tables:", [t.decode() for t in conn.tables()])

# ---------- create table (if missing) ----------
if TABLE.encode() not in conn.tables():
    conn.create_table(TABLE, FAMILIES)
    print(f"Table '{TABLE}' created")

table = conn.table(TABLE)

# ---------- insert ----------
rows = {
    "user#001": {"info:name": "Amine",   "info:city": "Tunis",  "stats:logins": "12"},
    "user#002": {"info:name": "Sarra",   "info:city": "Sfax",   "stats:logins": "7"},
    "user#003": {"info:name": "Youssef", "info:email": "y@example.com"},
    "user#010": {"info:name": "Ines",    "info:city": "Sousse", "stats:logins": "31"},
}
with table.batch(batch_size=100) as b:
    for rk, cols in rows.items():
        b.put(rk, cols)                      # str is encoded to bytes by happybase >= 1.x
b_extra = table.put("user#001", {"info:city": "Ariana"})   # new version of an existing cell
print(f"Inserted {len(rows)} rows")

# ---------- read back -> pandas ----------
def scan_to_df(tbl, **kw):
    recs = {}
    for key, data in tbl.scan(**kw):
        recs[key.decode()] = {tuple(c.decode().split(":", 1)): v.decode() for c, v in data.items()}
    df = pd.DataFrame.from_dict(recs, orient="index")
    if not df.empty:
        df.columns = pd.MultiIndex.from_tuples(df.columns, names=["family", "qualifier"])
        df = df.sort_index(axis=1)
    df.index.name = "row_key"
    return df

pd.set_option("display.width", 200)
print("\n=== scan 'users' ===")
print(scan_to_df(table))

print("\n=== get user#001 (3 versions of info:city) ===")
for val, ts in table.cells("user#001", "info:city", versions=3, include_timestamp=True):
    print(ts, val.decode())

conn.close()
