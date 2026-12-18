from __future__ import annotations

from pathlib import Path

import duckdb


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database=":memory:")
    con.execute("SET threads = 4")
    return con

def load_parquet(con: duckdb.DuckDBPyConnection, path: str | Path) -> None:
    p = str(Path(path).resolve())
    # Stream directly from Parquet via a view instead of duplicating large files into RAM.
    # DuckDB disallows prepared '?' parameters in CREATE VIEW, so use the relation API.
    con.read_parquet(p).create_view("raw_trips", replace=True)

def load_zone_lookup(con: duckdb.DuckDBPyConnection, path: str | Path | None) -> bool:
    if not path:
        return False
    p = str(Path(path).resolve())
    con.execute("CREATE OR REPLACE TEMP TABLE zone_lookup AS SELECT * FROM read_csv_auto(?, header=true)", [p])
    cols = {r[0].lower() for r in con.execute("DESCRIBE zone_lookup").fetchall()}
    required = {"locationid", "borough", "zone"}
    if not required.issubset(cols):
        raise ValueError(f"Zone lookup missing required columns: {sorted(required - cols)}")
    duplicate_keys = con.execute("SELECT COUNT(*) FROM (SELECT locationid FROM zone_lookup GROUP BY locationid HAVING COUNT(*) > 1)").fetchone()[0]
    if duplicate_keys:
        raise ValueError(f"Zone lookup contains {duplicate_keys} duplicate LocationID keys; refusing to risk row multiplication")
    return True
