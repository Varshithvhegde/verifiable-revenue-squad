from __future__ import annotations
import duckdb

class QueryBuilderAgent:
    """Builds a bounded, deterministic aggregation over a validated canonical view."""
    name = "query_builder"

    def prepare_canonical_view(self, con: duckdb.DuckDBPyConnection, mapping: dict[str, str], has_zones: bool) -> None:
        def q(identifier: str) -> str:
            return '"' + identifier.replace('"', '""') + '"'
        pu = q(mapping["pickup_location_id"])
        pay = q(mapping["payment_type"])
        amount = q(mapping["total_amount"])
        con.execute(f"""CREATE OR REPLACE TEMP VIEW canonical_trips AS
            SELECT {pu} AS pickup_location_raw,
                   TRY_CAST({pu} AS BIGINT) AS pickup_location_id,
                   COALESCE(NULLIF(TRIM(CAST({pay} AS VARCHAR)), ''), 'UNKNOWN') AS payment_type_raw,
                   {amount} AS total_amount_raw,
                   TRY_CAST({amount} AS DOUBLE) AS total_amount
            FROM raw_trips
        """)
        con.execute("CREATE OR REPLACE TEMP VIEW normalized_trips AS SELECT pickup_location_id, CASE payment_type_raw WHEN '1' THEN 'Credit card' WHEN '2' THEN 'Cash' WHEN '3' THEN 'No charge' WHEN '4' THEN 'Dispute' WHEN '5' THEN 'Unknown' WHEN '6' THEN 'Voided trip' ELSE CASE WHEN UPPER(payment_type_raw) = 'UNKNOWN' THEN 'Unknown' ELSE payment_type_raw END END AS payment_type, total_amount FROM canonical_trips")
        if has_zones:
            con.execute("""CREATE OR REPLACE TEMP VIEW reportable_trips AS
                SELECT COALESCE(z.zone, 'Unknown zone') AS pickup_zone,
                       COALESCE(z.borough, 'Unknown borough') AS pickup_borough,
                       n.payment_type, n.total_amount
                FROM normalized_trips n LEFT JOIN zone_lookup z
                  ON TRY_CAST(z.locationid AS BIGINT) = n.pickup_location_id
            """)
        else:
            con.execute("""CREATE OR REPLACE TEMP VIEW reportable_trips AS
                SELECT COALESCE(CAST(pickup_location_id AS VARCHAR), 'UNKNOWN') AS pickup_zone,
                       'Zone lookup unavailable' AS pickup_borough, payment_type, total_amount
                FROM normalized_trips
            """)

    def repair(self, con: duckdb.DuckDBPyConnection, mapping: dict[str, str], has_zones: bool, feedback: list[str]) -> None:
        """Rebuild the canonical views after verifier feedback without changing the contract.

        The builder is intentionally not allowed to "fix" a failed check by changing
        revenue semantics. It refreshes its materialized plan and the next bounded
        attempt reruns the reviewed aggregation. Persistent failures become refusal.
        """
        self.prepare_canonical_view(con, mapping, has_zones)

    def build_sql(self) -> str:
        # Static, reviewed SQL: LLM-generated SQL is intentionally not executed.
        return """SELECT pickup_borough, pickup_zone, payment_type,
       SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count
FROM reportable_trips
GROUP BY pickup_borough, pickup_zone, payment_type
ORDER BY pickup_borough, pickup_zone, payment_type"""

    def execute(self, con: duckdb.DuckDBPyConnection) -> list[dict]:
        cursor = con.execute(self.build_sql())
        columns = [item[0] for item in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
