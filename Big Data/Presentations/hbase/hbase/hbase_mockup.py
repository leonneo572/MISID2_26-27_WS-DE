"""
Mock-up of Apache HBase using Python + pandas.

HBase data model:  table -> row key -> column family:qualifier -> [(timestamp, value), ...]
Here every table is stored as a dict of cells, and rendered as a DataFrame
with sorted row keys and (family, qualifier) MultiIndex columns.
"""
import time
import pandas as pd

class MockHBase:
    def __init__(self):
        self.tables = {}    # name -> {"families": [...], "cells": {row: {(cf, cq): [(ts, val), ...]}}}
        self._ts = int(time.time() * 1000)

    def _next_ts(self):
        self._ts += 1
        return self._ts

    # ---------- DDL ----------
    def create_table(self, name, families):
        self.tables[name] = {"families": list(families), "cells": {}}

    # ---------- DML ----------
    def put(self, table, row_key, data, ts=None):
        """data = {'cf:cq': value}"""
        t = self.tables[table]
        for col, val in data.items():
            cf, cq = col.split(":", 1)
            if cf not in t["families"]:
                raise ValueError(f"Unknown column family '{cf}'")
            versions = t["cells"].setdefault(row_key, {}).setdefault((cf, cq), [])
            versions.append((ts or self._next_ts(), val))
            versions.sort(reverse=True)          # newest first, like HBase

    def delete(self, table, row_key):
        self.tables[table]["cells"].pop(row_key, None)

    def get(self, table, row_key, versions=1):
        row = self.tables[table]["cells"].get(row_key, {})
        return {f"{cf}:{cq}": [v for _, v in vs[:versions]] for (cf, cq), vs in row.items()}

    # ---------- Views ----------
    def to_df(self, table, start_row=None, stop_row=None, families=None):
        """Scan -> DataFrame (latest version of each cell)."""
        rows = {}
        for rk in sorted(self.tables[table]["cells"]):
            if start_row is not None and rk < start_row:
                continue
            if stop_row is not None and rk >= stop_row:
                continue
            rows[rk] = {
                (cf, cq): vs[0][1]
                for (cf, cq), vs in self.tables[table]["cells"][rk].items()
                if families is None or cf in families
            }
        df = pd.DataFrame.from_dict(rows, orient="index")
        if not df.empty:
            df.columns = pd.MultiIndex.from_tuples(df.columns, names=["family", "qualifier"])
            df = df.sort_index(axis=1)
        df.index.name = "row_key"
        return df

    def cells_df(self, table):
        """Long format: every stored cell version (like `scan` with VERSIONS=>n)."""
        recs = [
            {"row_key": rk, "column": f"{cf}:{cq}", "timestamp": ts, "value": v}
            for rk, cols in sorted(self.tables[table]["cells"].items())
            for (cf, cq), vs in cols.items() for ts, v in vs
        ]
        df = pd.DataFrame(recs)
        df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms")
        return df.sort_values(["row_key", "column", "timestamp"], ascending=[True, True, False])


if __name__ == "__main__":
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", None)

    hb = MockHBase()
    hb.create_table("users", families=["info", "stats"])

    # --- fill ---
    hb.put("users", "user#001", {"info:name": "Amine",  "info:city": "Tunis", "stats:logins": 12})
    hb.put("users", "user#002", {"info:name": "Sarra",  "info:city": "Sfax",  "stats:logins": 7})
    hb.put("users", "user#003", {"info:name": "Youssef", "info:email": "y@example.com"})
    hb.put("users", "user#010", {"info:name": "Ines",   "info:city": "Sousse", "stats:logins": 31})
    hb.put("users", "user#001", {"info:city": "Ariana", "stats:logins": 13})   # new versions

    # --- show up ---
    print("=== scan 'users' (latest versions) ===")
    print(hb.to_df("users"), "\n")

    print("=== scan 'users', STARTROW=user#002, STOPROW=user#010 ===")
    print(hb.to_df("users", start_row="user#002", stop_row="user#010"), "\n")

    print("=== scan 'users', only family 'stats' ===")
    print(hb.to_df("users", families=["stats"]), "\n")

    print("=== get 'users', 'user#001' (VERSIONS=>2) ===")
    print(hb.get("users", "user#001", versions=2), "\n")

    print("=== all cell versions (long format) ===")
    print(hb.cells_df("users").to_string(index=False))
