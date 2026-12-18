from __future__ import annotations
import math
import duckdb
from ..models import VerificationResult

class IndependentVerifierAgent:
    """Independently reconstructs the canonical data and verifies the published output.

    It does not read the builder's views, SQL, prompt or reasoning. It resolves the
    source fields again from the contract, builds its own verifier_trips view from
    raw_trips, and independently recomputes every group and the overall total.
    """
    name = "independent_verifier"

    def _build_independent_view(self, con: duckdb.DuckDBPyConnection, contract: dict, builder_mapping: dict[str, str], has_zones: bool) -> list[str]:
        observed_rows = con.execute("DESCRIBE raw_trips").fetchall()
        observed = {str(row[0]).lower(): str(row[0]) for row in observed_rows}
        mapping: dict[str, str] = {}
        errors: list[str] = []
        for canonical, spec in contract["required_fields"].items():
            candidates = list(dict.fromkeys(observed[a.lower()] for a in spec.get("aliases", []) if a.lower() in observed))
            if len(candidates) != 1:
                errors.append(f"Verifier independently resolved {len(candidates)} candidates for {canonical}; expected exactly one")
                continue
            mapping[canonical] = candidates[0]
        if mapping != builder_mapping:
            errors.append(f"Verifier mapping differs from drift analyst mapping: verifier={mapping}, drift={builder_mapping}")
        if errors:
            return errors

        def quote(identifier: str) -> str:
            return '"' + identifier.replace('"', '""') + '"'
        pu, pay, amount = (quote(mapping[k]) for k in ("pickup_location_id", "payment_type", "total_amount"))
        con.execute(f"""CREATE OR REPLACE TEMP VIEW verifier_canonical AS
            SELECT {pu} AS pickup_location_raw,
                   TRY_CAST({pu} AS BIGINT) AS pickup_location_id,
                   COALESCE(NULLIF(TRIM(CAST({pay} AS VARCHAR)), ''), 'UNKNOWN') AS payment_type_raw,
                   {amount} AS total_amount_raw,
                   TRY_CAST({amount} AS DOUBLE) AS total_amount
            FROM raw_trips
        """)
        con.execute("""CREATE OR REPLACE TEMP VIEW verifier_normalized AS
            SELECT pickup_location_raw, pickup_location_id, total_amount_raw, total_amount,
              CASE payment_type_raw
                WHEN '1' THEN 'Credit card' WHEN '2' THEN 'Cash'
                WHEN '3' THEN 'No charge' WHEN '4' THEN 'Dispute'
                WHEN '5' THEN 'Unknown' WHEN '6' THEN 'Voided trip'
                ELSE CASE WHEN UPPER(payment_type_raw) = 'UNKNOWN' THEN 'Unknown' ELSE payment_type_raw END
              END AS payment_type
            FROM verifier_canonical
        """)
        if has_zones:
            con.execute("""CREATE OR REPLACE TEMP VIEW verifier_trips AS
                SELECT COALESCE(z.zone, 'Unknown zone') AS pickup_zone,
                       COALESCE(z.borough, 'Unknown borough') AS pickup_borough,
                       n.payment_type, n.total_amount, n.pickup_location_raw,
                       n.pickup_location_id, n.total_amount_raw
                FROM verifier_normalized n LEFT JOIN zone_lookup z
                  ON TRY_CAST(z.locationid AS BIGINT) = n.pickup_location_id
            """)
        else:
            con.execute("""CREATE OR REPLACE TEMP VIEW verifier_trips AS
                SELECT COALESCE(CAST(pickup_location_id AS VARCHAR), 'UNKNOWN') AS pickup_zone,
                       'Zone lookup unavailable' AS pickup_borough,
                       payment_type, total_amount, pickup_location_raw,
                       pickup_location_id, total_amount_raw
                FROM verifier_normalized
            """)
        return []

    def run(self, con: duckdb.DuckDBPyConnection, output_rows: list[dict], contract: dict,
            builder_mapping: dict[str, str], has_zones: bool) -> VerificationResult:
        checks: list[dict] = []
        errors: list[str] = []

        def record(name: str, passed: bool, detail: str, actual=None):
            checks.append({"name": name, "passed": bool(passed), "detail": detail, "actual": actual})
            if not passed:
                errors.append(f"{name}: {detail}")

        mapping_errors = self._build_independent_view(con, contract, builder_mapping, has_zones)
        record("independent_mapping", not mapping_errors,
               "Verifier independently resolves the same unique allow-listed source fields" if not mapping_errors else "; ".join(mapping_errors),
               mapping_errors)
        if mapping_errors:
            return VerificationResult(status="REJECTED", checks=checks, errors=errors)

        source_count, null_amounts, negative_count, zero_count, malformed_pickup, malformed_amount = con.execute(
            """SELECT COUNT(*),
                      COUNT(*) FILTER (WHERE total_amount IS NULL),
                      COUNT(*) FILTER (WHERE total_amount < 0),
                      COUNT(*) FILTER (WHERE total_amount = 0),
                      COUNT(*) FILTER (WHERE pickup_location_raw IS NOT NULL AND pickup_location_id IS NULL),
                      COUNT(*) FILTER (WHERE total_amount_raw IS NOT NULL AND total_amount IS NULL)
               FROM verifier_trips"""
        ).fetchone()
        source_count, null_amounts, negative_count, zero_count, malformed_pickup, malformed_amount = map(
            int, (source_count, null_amounts, negative_count, zero_count, malformed_pickup, malformed_amount)
        )
        record("no_null_revenue", null_amounts == 0, f"Null total_amount rows must be zero; observed {null_amounts}", null_amounts)
        record("valid_numeric_coercions", malformed_pickup == 0 and malformed_amount == 0,
               f"Invalid non-null pickup IDs={malformed_pickup}, invalid non-null amounts={malformed_amount}",
               {"malformed_pickup": malformed_pickup, "malformed_amount": malformed_amount})

        expected_rows = con.execute("""SELECT pickup_borough, pickup_zone, payment_type,
                                      SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count
                               FROM verifier_trips
                               GROUP BY pickup_borough, pickup_zone, payment_type""").fetchall()
        expected = {
            (str(borough), str(zone), str(payment)): (float(revenue or 0.0), int(count))
            for borough, zone, payment, revenue, count in expected_rows
        }
        actual = {}
        duplicate_keys = False
        for row in output_rows:
            key = (str(row["pickup_borough"]), str(row["pickup_zone"]), str(row["payment_type"]))
            if key in actual:
                duplicate_keys = True
            actual[key] = (float(row["revenue_usd"]), int(row["trip_count"]))
        record("unique_group_keys", not duplicate_keys and len(actual) == len(output_rows),
               "Each borough/zone/payment group must appear exactly once", len(actual))
        keys_match = set(actual) == set(expected)
        group_values_match = keys_match and all(
            actual[key][1] == expected[key][1]
            and math.isfinite(actual[key][0])
            and abs(actual[key][0] - expected[key][0]) <= max(0.01, abs(expected[key][0]) * 1e-9)
            for key in expected
        )
        record("group_by_group_reconciliation", group_values_match,
               "Every published borough/zone/payment group must match independently recomputed revenue and trip count",
               {"expected_groups": len(expected), "actual_groups": len(actual), "same_keys": keys_match})

        independent_total = float(con.execute("SELECT COALESCE(SUM(total_amount), 0) FROM verifier_trips").fetchone()[0] or 0.0)
        output_total = sum(float(row["revenue_usd"]) for row in output_rows)
        tolerance = max(0.01, abs(independent_total) * 1e-9)
        total_ok = math.isfinite(output_total) and abs(output_total - independent_total) <= tolerance
        record("revenue_reconciliation", total_ok,
               f"Grouped output must reconcile to independent source SUM within {tolerance:.8f}",
               {"output": output_total, "independent": independent_total, "tolerance": tolerance})
        output_count = sum(int(row["trip_count"]) for row in output_rows)
        record("row_count_reconciliation", output_count == source_count,
               f"Grouped trip counts ({output_count}) must equal source rows ({source_count})",
               {"output": output_count, "source": source_count})
        finite = all(math.isfinite(float(row["revenue_usd"])) for row in output_rows)
        record("finite_revenue", finite, "All output revenue values must be finite")
        record("negative_and_zero_values_reported", True,
               "Negative and zero values retained under contract policy",
               {"negative_rows": negative_count, "zero_rows": zero_count})
        return VerificationResult(status="ACCEPTED" if not errors else "REJECTED", checks=checks, errors=errors,
                                 metrics={"source_rows": source_count, "output_groups": len(output_rows),
                                          "revenue_usd": output_total, "negative_rows": negative_count,
                                          "zero_rows": zero_count, "null_revenue_rows": null_amounts})
