from __future__ import annotations

import json
import math
from typing import Any, Literal

import duckdb

from ..llm import BudgetExceededError, BudgetTracker, OpenAIJsonClient
from ..models import VerificationResult

DEFAULT_PAYMENT_CODES: dict[str, str] = {
    "0": "Flex Fare trip",
    "1": "Credit card",
    "2": "Cash",
    "3": "No charge",
    "4": "Dispute",
    "5": "Unknown",
    "6": "Voided trip",
}


def _quote_ident(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _build_payment_case_sql(contract: dict) -> str:
    codes = dict(DEFAULT_PAYMENT_CODES)
    raw_codes = contract.get("payment_codes")
    if isinstance(raw_codes, dict):
        for key, label in raw_codes.items():
            codes[str(key).strip()] = str(label)

    when_clauses = "\n                ".join(
        f"WHEN {_quote_literal(code)} THEN {_quote_literal(label)}"
        for code, label in codes.items()
    )
    return (
        "CASE payment_type_raw\n"
        f"                {when_clauses}\n"
        "                ELSE CASE WHEN UPPER(payment_type_raw) = 'UNKNOWN' THEN 'Unknown' ELSE payment_type_raw END\n"
        "              END"
    )


class IndependentVerifierAgent:
    """Independently reconstructs canonical data and verifies published output.

    Strictly isolated from the QueryBuilder's views, SQL, prompts, and reasoning.
    Resolves source columns independently from `DESCRIBE raw_trips` and `contract`
    (using `adapted_mapping` only as fallback for unseen non-allow-listed columns),
    builds its own `verifier_*` views, and checks every invariant against both
    `verifier_trips` and `raw_trips` directly.
    """

    name = "independent_verifier"

    def _describe_raw_trips(self, con: duckdb.DuckDBPyConnection) -> dict[str, tuple[str, str]]:
        observed_rows = con.execute("DESCRIBE raw_trips").fetchall()
        return {str(row[0]).lower(): (str(row[0]), str(row[1]).upper()) for row in observed_rows}

    def _resolve_mapping(
        self,
        observed: dict[str, tuple[str, str]],
        contract: dict,
        adapted_mapping: dict[str, str] | None,
    ) -> tuple[dict[str, str], list[str]]:
        mapping: dict[str, str] = {}
        errors: list[str] = []

        for canonical, spec in contract.get("required_fields", {}).items():
            aliases = spec.get("aliases", [])
            candidates = list(
                dict.fromkeys(
                    observed[alias.lower()][0]
                    for alias in aliases
                    if str(alias).lower() in observed
                )
            )
            if len(candidates) > 1:
                errors.append(
                    f"Verifier independently resolved {len(candidates)} candidates for {canonical}; expected exactly one"
                )
                continue

            if len(candidates) == 1:
                resolved = candidates[0]
                if adapted_mapping and canonical in adapted_mapping:
                    adapted_col = str(adapted_mapping[canonical])
                    if adapted_col.lower() != resolved.lower():
                        errors.append(
                            f"Verifier allow-list mapping for {canonical} ({resolved!r}) disagrees with adapted_mapping ({adapted_col!r})"
                        )
                        continue
                mapping[canonical] = resolved
                continue

            # Fallback only when an unseen column is not in contract allow-list aliases.
            if adapted_mapping and canonical in adapted_mapping:
                adapted_col = str(adapted_mapping[canonical])
                if adapted_col.lower() in observed:
                    mapping[canonical] = observed[adapted_col.lower()][0]
                    continue
                errors.append(
                    f"Verifier fallback column {adapted_col!r} for {canonical} does not exist in raw_trips"
                )
                continue

            errors.append(
                f"Verifier independently resolved 0 candidates for {canonical}; expected exactly one"
            )

        if len({col.lower() for col in mapping.values()}) != len(mapping):
            errors.append("Verifier mapping assigns multiple required fields to the same source column")

        return mapping, errors

    def _build_independent_views(
        self,
        con: duckdb.DuckDBPyConnection,
        contract: dict,
        mapping: dict[str, str],
        has_zones: bool,
    ) -> None:
        pu, pay, amount = (
            _quote_ident(mapping[key])
            for key in ("pickup_location_id", "payment_type", "total_amount")
        )
        con.execute(
            f"""CREATE OR REPLACE TEMP VIEW verifier_canonical AS
            SELECT {pu} AS pickup_location_raw,
                   TRY_CAST(NULLIF(REGEXP_REPLACE(TRIM(CAST({pu} AS VARCHAR)), '\\.0+$', ''), '') AS BIGINT) AS pickup_location_id,
                   COALESCE(NULLIF(REGEXP_REPLACE(TRIM(CAST({pay} AS VARCHAR)), '\\.0+$', ''), ''), 'UNKNOWN') AS payment_type_raw,
                   {amount} AS total_amount_raw,
                   TRY_CAST({amount} AS DOUBLE) AS total_amount
            FROM raw_trips"""
        )

        payment_case_sql = _build_payment_case_sql(contract)
        con.execute(
            f"""CREATE OR REPLACE TEMP VIEW verifier_normalized AS
            SELECT pickup_location_raw,
                   pickup_location_id,
                   total_amount_raw,
                   total_amount,
                   {payment_case_sql} AS payment_type
            FROM verifier_canonical"""
        )

        if has_zones:
            con.execute(
                """CREATE OR REPLACE TEMP VIEW verifier_trips AS
                SELECT COALESCE(z.zone, 'Unknown zone') AS pickup_zone,
                       COALESCE(z.borough, 'Unknown borough') AS pickup_borough,
                       n.payment_type,
                       n.total_amount,
                       n.pickup_location_raw,
                       n.pickup_location_id,
                       n.total_amount_raw
                FROM verifier_normalized n
                LEFT JOIN zone_lookup z
                  ON TRY_CAST(z.locationid AS BIGINT) = n.pickup_location_id"""
            )
        else:
            con.execute(
                """CREATE OR REPLACE TEMP VIEW verifier_trips AS
                SELECT COALESCE(CAST(pickup_location_id AS VARCHAR), 'UNKNOWN') AS pickup_zone,
                       'Zone lookup unavailable' AS pickup_borough,
                       payment_type,
                       total_amount,
                       pickup_location_raw,
                       pickup_location_id,
                       total_amount_raw
                FROM verifier_normalized"""
            )

    def _compute_out_of_month_rows(
        self,
        con: duckdb.DuckDBPyConnection,
        observed: dict[str, tuple[str, str]],
        month: str | None,
    ) -> tuple[int, str | None]:
        if not month:
            return 0, None
        dt_col = None
        for candidate in ("tpep_pickup_datetime", "pickup_datetime"):
            if candidate in observed:
                dt_col = observed[candidate][0]
                break
        if dt_col is None:
            return 0, None

        qdt = _quote_ident(dt_col)
        count = con.execute(
            f"SELECT COUNT(*) FILTER (WHERE STRFTIME(TRY_CAST({qdt} AS TIMESTAMP), '%Y-%m') != ?) FROM raw_trips",
            [month],
        ).fetchone()[0]
        return int(count or 0), dt_col

    def _parse_output_rows(
        self,
        output_rows: list[dict],
    ) -> tuple[dict[tuple[str, str, str], tuple[float, int]], bool, bool, float, int]:
        actual: dict[tuple[str, str, str], tuple[float, int]] = {}
        duplicate_keys = False
        parse_ok = True
        output_total = 0.0
        output_count = 0

        for row in output_rows:
            try:
                key = (
                    str(row["pickup_borough"]),
                    str(row["pickup_zone"]),
                    str(row["payment_type"]),
                )
                rev = float(row["revenue_usd"])
                cnt = int(row["trip_count"])
            except (KeyError, TypeError, ValueError):
                parse_ok = False
                continue
            if key in actual:
                duplicate_keys = True
            actual[key] = (rev, cnt)
            output_total += rev
            output_count += cnt

        return actual, duplicate_keys, parse_ok, output_total, output_count

    def _run_isolated_llm_audit(
        self,
        llm_client: OpenAIJsonClient,
        tracker: BudgetTracker | None,
        contract: dict,
        checks: list[dict[str, Any]],
        metrics: dict[str, Any],
        hard_status: Literal["ACCEPTED", "REJECTED"],
        month: str | None,
    ) -> tuple[str | None, list[dict[str, Any]]]:
        contract_summary = {
            "contract_version": contract.get("contract_version"),
            "name": contract.get("name"),
            "currency": contract.get("currency"),
            "null_policy": contract.get("null_policy"),
            "negative_amount_policy": contract.get("negative_amount_policy"),
            "zero_amount_policy": contract.get("zero_amount_policy"),
            "unknown_payment_policy": contract.get("unknown_payment_policy"),
        }
        checks_summary = [
            {
                "name": check["name"],
                "passed": check["passed"],
                "detail": check["detail"],
            }
            for check in checks
        ]
        payload = {
            "month": month,
            "hard_verification_status": hard_status,
            "contract": contract_summary,
            "checks": checks_summary,
            "metrics": metrics,
        }
        system_prompt = (
            "You are an independent financial audit reviewer. "
            "Given ONLY the contract policy summary, hard verification check results, and aggregate metrics, "
            "produce a concise 2-sentence finance sign-off (if ACCEPTED) or rejection/escalation summary (if REJECTED). "
            "You CANNOT override or flip a REJECTED hard_verification_status to ACCEPTED. "
            'Return strict JSON: {"verdict": "ACCEPTED" | "REJECTED", "audit_summary": "<2 sentences>"}.'
        )
        user_prompt = json.dumps(payload, default=str)
        active_tracker = tracker if tracker is not None else BudgetTracker()
        parsed, llm_tool_calls = llm_client.run_tool_loop(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            tools=[],
            tool_handlers={},
            tracker=active_tracker,
            max_turns=1,
        )
        raw_summary = parsed.get("audit_summary")
        audit_summary = str(raw_summary).strip() if raw_summary is not None else None
        if audit_summary == "":
            audit_summary = None
        audit_calls = list(llm_tool_calls)
        audit_calls.append(
            {
                "tool": "isolated_llm_audit_summary",
                "hard_status": hard_status,
                "llm_verdict": parsed.get("verdict"),
                "audit_summary": audit_summary,
            }
        )
        return audit_summary, audit_calls

    def run(
        self,
        con: duckdb.DuckDBPyConnection,
        output_rows: list[dict],
        contract: dict,
        has_zones: bool,
        adapted_mapping: dict[str, str] | None = None,
        month: str | None = None,
        llm_client: OpenAIJsonClient | None = None,
        tracker: BudgetTracker | None = None,
    ) -> VerificationResult:
        if tracker is not None:
            tracker.record_step("independent_verifier")

        checks: list[dict[str, Any]] = []
        errors: list[str] = []
        tool_calls: list[dict[str, Any]] = []

        def record(name: str, passed: bool, detail: str, actual: Any = None) -> None:
            entry = {
                "name": name,
                "passed": bool(passed),
                "detail": detail,
                "actual": actual,
            }
            checks.append(entry)
            tool_calls.append(
                {
                    "tool": "independent_duckdb_check",
                    "check": name,
                    "passed": bool(passed),
                    "detail": detail,
                    "actual": actual,
                }
            )
            if not passed:
                errors.append(f"{name}: {detail}")

        observed = self._describe_raw_trips(con)
        mapping, mapping_errors = self._resolve_mapping(observed, contract, adapted_mapping)
        record(
            "independent_mapping",
            not mapping_errors,
            "Verifier independently resolves the required source fields"
            if not mapping_errors
            else "; ".join(mapping_errors),
            mapping_errors if mapping_errors else mapping,
        )

        if mapping_errors:
            early_metrics = {
                "source_rows": 0,
                "output_groups": len(output_rows),
                "revenue_usd": 0.0,
                "negative_rows": 0,
                "zero_rows": 0,
                "null_revenue_rows": 0,
                "nonfinite_revenue_rows": 0,
                "out_of_month_rows": 0,
            }
            audit_summary = None
            if llm_client is not None and llm_client.is_enabled():
                try:
                    audit_summary, llm_calls = self._run_isolated_llm_audit(
                        llm_client, tracker, contract, checks, early_metrics, "REJECTED", month
                    )
                    tool_calls.extend(llm_calls)
                except BudgetExceededError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    tool_calls.append({"tool": "isolated_llm_audit_summary", "error": str(exc)})
            return VerificationResult(
                status="REJECTED",
                checks=checks,
                errors=errors,
                metrics=early_metrics,
                tool_calls=tool_calls,
                audit_summary=audit_summary,
            )

        self._build_independent_views(con, contract, mapping, has_zones)

        (
            source_count,
            null_amounts,
            nonfinite_amounts,
            negative_count,
            zero_count,
            malformed_pickup,
            malformed_amount,
        ) = con.execute(
            """SELECT COUNT(*),
                      COUNT(*) FILTER (WHERE total_amount IS NULL),
                      COUNT(*) FILTER (WHERE total_amount IS NOT NULL AND (ISNAN(total_amount) OR ISINF(total_amount))),
                      COUNT(*) FILTER (WHERE total_amount < 0),
                      COUNT(*) FILTER (WHERE total_amount = 0),
                      COUNT(*) FILTER (WHERE pickup_location_raw IS NOT NULL AND pickup_location_id IS NULL),
                      COUNT(*) FILTER (WHERE total_amount_raw IS NOT NULL AND total_amount IS NULL)
               FROM verifier_trips"""
        ).fetchone()
        (
            source_count,
            null_amounts,
            nonfinite_amounts,
            negative_count,
            zero_count,
            malformed_pickup,
            malformed_amount,
        ) = map(
            int,
            (
                source_count,
                null_amounts,
                nonfinite_amounts,
                negative_count,
                zero_count,
                malformed_pickup,
                malformed_amount,
            ),
        )

        record(
            "no_null_revenue",
            null_amounts == 0,
            f"Null total_amount rows must be zero; observed {null_amounts}",
            null_amounts,
        )
        record(
            "no_nonfinite_revenue",
            nonfinite_amounts == 0,
            f"Non-finite (NaN/Inf) total_amount rows must be zero; observed {nonfinite_amounts}",
            nonfinite_amounts,
        )
        record(
            "valid_numeric_coercions",
            malformed_pickup == 0 and malformed_amount == 0,
            f"Invalid non-null pickup IDs={malformed_pickup}, invalid non-null amounts={malformed_amount}",
            {"malformed_pickup": malformed_pickup, "malformed_amount": malformed_amount},
        )

        actual, duplicate_keys, parse_ok, output_total, output_count = self._parse_output_rows(output_rows)
        record(
            "unique_group_keys",
            parse_ok and not duplicate_keys and len(actual) == len(output_rows),
            "Each borough/zone/payment group must appear exactly once with valid fields",
            len(actual),
        )

        expected_rows = con.execute(
            """SELECT pickup_borough, pickup_zone, payment_type,
                      SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count
               FROM verifier_trips
               GROUP BY pickup_borough, pickup_zone, payment_type"""
        ).fetchall()
        expected = {
            (str(borough), str(zone), str(payment)): (
                float(revenue if revenue is not None else 0.0),
                int(count),
            )
            for borough, zone, payment, revenue, count in expected_rows
        }

        keys_match = parse_ok and set(actual) == set(expected)
        group_values_match = keys_match and all(
            actual[key][1] == expected[key][1]
            and math.isfinite(actual[key][0])
            and math.isfinite(expected[key][0])
            and abs(actual[key][0] - expected[key][0]) <= max(0.01, abs(expected[key][0]) * 1e-9)
            for key in expected
        )
        record(
            "group_by_group_reconciliation",
            group_values_match,
            "Every published borough/zone/payment group must match independently recomputed revenue and trip count",
            {"expected_groups": len(expected), "actual_groups": len(actual), "same_keys": keys_match},
        )

        amount_ident = _quote_ident(mapping["total_amount"])
        raw_count_val, raw_total_val = con.execute(
            f"SELECT COUNT(*), COALESCE(SUM(TRY_CAST({amount_ident} AS DOUBLE)), 0.0) FROM raw_trips"
        ).fetchone()
        raw_count = int(raw_count_val or 0)
        raw_total = float(raw_total_val if raw_total_val is not None else 0.0)
        raw_tolerance = max(0.01, abs(raw_total) * 1e-9) if math.isfinite(raw_total) else 0.01
        raw_reconciles = (
            parse_ok
            and output_count == raw_count
            and math.isfinite(raw_total)
            and math.isfinite(output_total)
            and abs(output_total - raw_total) <= raw_tolerance
        )
        record(
            "raw_source_reconciliation",
            raw_reconciles,
            f"Grouped output must reconcile directly to raw_trips COUNT(*)={raw_count} and SUM={raw_total:.4f} without zone join",
            {
                "output_count": output_count,
                "raw_count": raw_count,
                "output_total": output_total,
                "raw_total": raw_total,
                "tolerance": raw_tolerance,
            },
        )

        independent_total_val = con.execute(
            "SELECT COALESCE(SUM(total_amount), 0.0) FROM verifier_trips"
        ).fetchone()[0]
        independent_total = float(independent_total_val if independent_total_val is not None else 0.0)
        tolerance = max(0.01, abs(independent_total) * 1e-9) if math.isfinite(independent_total) else 0.01
        total_ok = (
            parse_ok
            and math.isfinite(output_total)
            and math.isfinite(independent_total)
            and abs(output_total - independent_total) <= tolerance
        )
        record(
            "revenue_reconciliation",
            total_ok,
            f"Grouped output must reconcile to independent source SUM within {tolerance:.8f}",
            {"output": output_total, "independent": independent_total, "tolerance": tolerance},
        )

        record(
            "row_count_reconciliation",
            parse_ok and output_count == source_count,
            f"Grouped trip counts ({output_count}) must equal source rows ({source_count})",
            {"output": output_count, "source": source_count},
        )

        finite = parse_ok and all(math.isfinite(float(row["revenue_usd"])) for row in output_rows)
        record("finite_revenue", finite, "All output revenue values must be finite")

        out_of_month_rows, dt_col = self._compute_out_of_month_rows(con, observed, month)
        if month and dt_col is not None:
            out_of_month_ratio = (out_of_month_rows / source_count) if source_count > 0 else 0.0
            month_ok = out_of_month_ratio <= 0.05
            record(
                "month_consistency",
                month_ok,
                f"Out-of-month rows for {month} ({dt_col}): {out_of_month_rows}/{source_count} ({out_of_month_ratio * 100:.4f}%, max allowed 5.0%)",
                {
                    "month": month,
                    "datetime_column": dt_col,
                    "out_of_month_rows": out_of_month_rows,
                    "source_rows": source_count,
                    "out_of_month_pct": round(out_of_month_ratio * 100, 4),
                },
            )
        else:
            reason = "month not provided" if not month else "no pickup datetime column in raw_trips"
            record(
                "month_consistency",
                True,
                f"Skipped month consistency check ({reason})",
                {"month": month, "out_of_month_rows": out_of_month_rows},
            )

        record(
            "negative_and_zero_values_reported",
            True,
            "Negative, zero, null, non-finite, and out-of-month counts recorded under contract policy",
            {
                "negative_rows": negative_count,
                "zero_rows": zero_count,
                "null_revenue_rows": null_amounts,
                "nonfinite_revenue_rows": nonfinite_amounts,
                "out_of_month_rows": out_of_month_rows,
            },
        )

        metrics = {
            "source_rows": source_count,
            "output_groups": len(output_rows),
            "revenue_usd": output_total,
            "negative_rows": negative_count,
            "zero_rows": zero_count,
            "null_revenue_rows": null_amounts,
            "nonfinite_revenue_rows": nonfinite_amounts,
            "out_of_month_rows": out_of_month_rows,
        }
        hard_status: Literal["ACCEPTED", "REJECTED"] = "ACCEPTED" if not errors else "REJECTED"

        audit_summary: str | None = None
        if llm_client is not None and llm_client.is_enabled():
            try:
                audit_summary, llm_calls = self._run_isolated_llm_audit(
                    llm_client, tracker, contract, checks, metrics, hard_status, month
                )
                tool_calls.extend(llm_calls)
            except BudgetExceededError:
                raise
            except Exception as exc:  # noqa: BLE001
                tool_calls.append({"tool": "isolated_llm_audit_summary", "error": str(exc)})

        # Invariant: LLM output can never flip REJECTED to ACCEPTED.
        return VerificationResult(
            status=hard_status,
            checks=checks,
            errors=errors,
            metrics=metrics,
            tool_calls=tool_calls,
            audit_summary=audit_summary,
        )
