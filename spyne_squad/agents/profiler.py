from __future__ import annotations
import duckdb
from ..models import ColumnProfile, DatasetProfile
from ..fingerprint import sha256_file

class ProfilerAgent:
    """Profiles the actual source through DuckDB; it never answers from model memory.

    Uses one aggregate scan over the Parquet table so monthly TLC files are not
    rescanned once per column. Distinct counts are approximate by design.
    """
    name = "profiler"

    def run(self, con: duckdb.DuckDBPyConnection, source_path: str, source_fingerprint: str | None = None) -> DatasetProfile:
        schema = con.execute("DESCRIBE raw_trips").fetchall()
        if not schema:
            return DatasetProfile(row_count=0, columns=[], source_fingerprint=source_fingerprint or sha256_file(source_path), source_path=source_path, warnings=["Source contains no columns"])

        def quote(identifier: str) -> str:
            return '"' + str(identifier).replace('"', '""') + '"'

        expressions = ["COUNT(*) AS __row_count"]
        for index, (col_name, col_type, *_rest) in enumerate(schema):
            col = quote(str(col_name))
            expressions.append(f"COUNT(*) FILTER (WHERE {col} IS NULL) AS __null_{index}")
            expressions.append(f"APPROX_COUNT_DISTINCT({col}) AS __distinct_{index}")
            if any(t in str(col_type).upper() for t in ("INT", "DOUBLE", "FLOAT", "DECIMAL", "HUGEINT")):
                expressions.append(f"MIN({col}) AS __min_{index}")
                expressions.append(f"MAX({col}) AS __max_{index}")

        values = con.execute("SELECT " + ", ".join(expressions) + " FROM raw_trips").fetchone()
        row_count = int(values[0])
        cursor = 1
        profiles = []
        for index, (col_name, col_type, *_rest) in enumerate(schema):
            null_count = int(values[cursor] or 0); cursor += 1
            distinct = int(values[cursor] or 0); cursor += 1
            min_value = max_value = None
            if any(t in str(col_type).upper() for t in ("INT", "DOUBLE", "FLOAT", "DECIMAL", "HUGEINT")):
                min_value, max_value = values[cursor], values[cursor + 1]; cursor += 2
                min_value = str(min_value) if min_value is not None else None
                max_value = str(max_value) if max_value is not None else None
            profiles.append(ColumnProfile(name=str(col_name), logical_type=str(col_type), null_count=null_count, null_pct=round(null_count / row_count * 100, 4) if row_count else 0.0, distinct_count=distinct, min_value=min_value, max_value=max_value))

        warnings = ["Distinct counts are approximate (DuckDB APPROX_COUNT_DISTINCT)."]
        if row_count == 0:
            warnings.append("Source contains zero rows")
        return DatasetProfile(row_count=row_count, columns=profiles, source_fingerprint=source_fingerprint or sha256_file(source_path), source_path=source_path, warnings=warnings)
