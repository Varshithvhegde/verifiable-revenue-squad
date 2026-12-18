from __future__ import annotations

from typing import Any

import duckdb

from ..fingerprint import sha256_file
from ..llm import BudgetTracker
from ..models import ColumnProfile, DatasetProfile

_NUMERIC_TYPE_TOKENS = ("INT", "DOUBLE", "FLOAT", "DECIMAL", "HUGEINT", "REAL", "NUMERIC")
_FLOAT_TYPE_TOKENS = ("DOUBLE", "FLOAT", "REAL")


def _quote_ident(identifier: str) -> str:
    return '"' + str(identifier).replace('"', '""') + '"'


def _format_dt(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


class ProfilerAgent:
    """Profiles the actual source through DuckDB; it never answers from model memory.

    Uses one aggregate scan over the Parquet table so monthly TLC files are not
    rescanned once per column. Distinct counts are approximate by design.
    """

    name = "profiler"

    def run(
        self,
        con: duckdb.DuckDBPyConnection,
        source_path: str,
        source_fingerprint: str | None = None,
        month: str | None = None,
        tracker: BudgetTracker | None = None,
    ) -> DatasetProfile:
        if tracker is not None:
            tracker.record_step("profiler")

        fingerprint = source_fingerprint or sha256_file(source_path)
        schema = con.execute("DESCRIBE raw_trips").fetchall()
        if not schema:
            return DatasetProfile(
                row_count=0,
                columns=[],
                source_fingerprint=fingerprint,
                source_path=source_path,
                warnings=["Source contains no columns"],
            )

        expressions = ["COUNT(*) AS __row_count"]
        params: list[Any] = []
        col_meta: list[tuple[str, str, bool, bool]] = []

        for index, (col_name, col_type, *_rest) in enumerate(schema):
            name_str = str(col_name)
            type_str = str(col_type)
            type_upper = type_str.upper()
            col = _quote_ident(name_str)
            is_numeric = any(tok in type_upper for tok in _NUMERIC_TYPE_TOKENS)
            is_float = any(tok in type_upper for tok in _FLOAT_TYPE_TOKENS)
            col_meta.append((name_str, type_str, is_numeric, is_float))

            expressions.append(f"COUNT(*) FILTER (WHERE {col} IS NULL) AS __null_{index}")
            expressions.append(f"APPROX_COUNT_DISTINCT({col}) AS __distinct_{index}")
            if is_numeric:
                expressions.append(f"MIN({col}) AS __min_{index}")
                expressions.append(f"MAX({col}) AS __max_{index}")
            if is_float:
                expressions.append(
                    f"COUNT(*) FILTER (WHERE ISNAN({col}) OR ISINF({col})) AS __nonfinite_{index}"
                )

        col_names_lower = {name.lower(): name for name, _, _, _ in col_meta}
        pickup_col = (
            col_names_lower.get("tpep_pickup_datetime")
            or col_names_lower.get("pickup_datetime")
        )
        if pickup_col is not None:
            q_pickup = _quote_ident(pickup_col)
            expressions.append(f"MIN(TRY_CAST({q_pickup} AS TIMESTAMP)) AS __min_pickup_dt")
            expressions.append(f"MAX(TRY_CAST({q_pickup} AS TIMESTAMP)) AS __max_pickup_dt")
            if month:
                expressions.append(
                    f"COUNT(*) FILTER (WHERE STRFTIME(TRY_CAST({q_pickup} AS TIMESTAMP), '%Y-%m') != ?) "
                    "AS __out_of_month_rows"
                )
                params.append(month)

        values = con.execute(
            "SELECT " + ", ".join(expressions) + " FROM raw_trips",
            params,
        ).fetchone()
        row_count = int(values[0] or 0)
        cursor = 1
        profiles: list[ColumnProfile] = []

        for name_str, type_str, is_numeric, is_float in col_meta:
            null_count = int(values[cursor] or 0)
            cursor += 1
            distinct = int(values[cursor] or 0)
            cursor += 1

            min_value = max_value = None
            if is_numeric:
                raw_min, raw_max = values[cursor], values[cursor + 1]
                cursor += 2
                min_value = str(raw_min) if raw_min is not None else None
                max_value = str(raw_max) if raw_max is not None else None

            nonfinite_count = 0
            if is_float:
                nonfinite_count = int(values[cursor] or 0)
                cursor += 1

            profiles.append(
                ColumnProfile(
                    name=name_str,
                    logical_type=type_str,
                    null_count=null_count,
                    null_pct=round(null_count / row_count * 100, 4) if row_count else 0.0,
                    distinct_count=distinct,
                    nonfinite_count=nonfinite_count,
                    min_value=min_value,
                    max_value=max_value,
                )
            )

        min_pickup_datetime: str | None = None
        max_pickup_datetime: str | None = None
        out_of_month_rows = 0
        if pickup_col is not None:
            min_pickup_datetime = _format_dt(values[cursor])
            max_pickup_datetime = _format_dt(values[cursor + 1])
            cursor += 2
            if month:
                out_of_month_rows = int(values[cursor] or 0)
                cursor += 1

        warnings = ["Distinct counts are approximate (DuckDB APPROX_COUNT_DISTINCT)."]
        if row_count == 0:
            warnings.append("Source contains zero rows")
        nonfinite_cols = [
            f"{col.name} ({col.nonfinite_count})"
            for col in profiles
            if col.nonfinite_count > 0
        ]
        if nonfinite_cols:
            warnings.append(
                f"Non-finite (NaN/Inf) values detected in columns: {', '.join(nonfinite_cols)}"
            )
        if out_of_month_rows > 0:
            warnings.append(
                f"{out_of_month_rows} rows fall outside requested month {month}"
            )

        return DatasetProfile(
            row_count=row_count,
            columns=profiles,
            source_fingerprint=fingerprint,
            source_path=source_path,
            min_pickup_datetime=min_pickup_datetime,
            max_pickup_datetime=max_pickup_datetime,
            out_of_month_rows=out_of_month_rows,
            warnings=warnings,
        )
