from __future__ import annotations

import csv
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .agents import (
    DriftAnalystAgent,
    IndependentVerifierAgent,
    ProfilerAgent,
    QueryBuilderAgent,
)
from .contract import load_contract
from .db import connect, load_parquet, load_zone_lookup
from .fingerprint import sha256_file, sha256_text
from .llm import BudgetExceededError, BudgetTracker, OpenAIJsonClient
from .models import BudgetConfig, DatasetProfile, DriftDecision
from .persistence import RunStore


class SquadOrchestrator:
    """Deterministic workflow controller with durable stage artifacts, bounded LLM usage, and retries."""

    def __init__(
        self,
        contract_path: str | Path | None = None,
        db_path: str | Path = "runs/state.sqlite",
        output_dir: str | Path = "runs",
        llm_client: OpenAIJsonClient | None = None,
        budget: BudgetConfig | None = None,
        use_llm: bool = True,
    ) -> None:
        self.contract = load_contract(contract_path)
        self.db_path = Path(db_path)
        self.output_dir = Path(output_dir)
        self.budget = budget or BudgetConfig()
        if not use_llm:
            self.llm_client = OpenAIJsonClient(model=self.budget.model, disabled=True)
        elif llm_client is not None:
            self.llm_client = llm_client
        else:
            self.llm_client = OpenAIJsonClient(model=self.budget.model, disabled=False)

        self.profiler = ProfilerAgent()
        self.drift = DriftAnalystAgent()
        self.builder = QueryBuilderAgent()
        self.verifier = IndependentVerifierAgent()

    def run(
        self,
        month: str,
        parquet_path: str,
        zone_lookup_path: str | None = None,
        run_id: str | None = None,
        resume: bool = False,
        max_repairs: int = 2,
    ) -> dict[str, Any]:
        try:
            datetime.strptime(month, "%Y-%m")
        except ValueError as exc:
            raise ValueError("Month must be YYYY-MM") from exc

        run_id = run_id or f"{month}-{uuid.uuid4().hex[:8]}"
        run_dir = self.output_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        store = RunStore(self.db_path)
        store.ensure_run(run_id, month)

        tracker = BudgetTracker(
            max_steps=self.budget.max_steps,
            max_cost_usd=self.budget.max_cost_usd,
            model=self.budget.model,
        )

        source_fp = sha256_file(parquet_path)
        zone_fp = sha256_file(zone_lookup_path) if zone_lookup_path else "no-zone-lookup"
        contract_fp = sha256_text(json.dumps(self.contract, sort_keys=True))
        pipeline_fp = sha256_text(f"{month}|{source_fp}|{zone_fp}|{contract_fp}")

        if resume:
            cached_final = store.load(run_id, "final_report")
            if (
                isinstance(cached_final, dict)
                and cached_final.get("pipeline_fingerprint") == pipeline_fp
                and cached_final.get("status") == "ACCEPTED"
            ):
                store.event(
                    run_id,
                    "RESUME",
                    "RESUMED_COMPLETED_RUN",
                    {"pipeline_fingerprint": pipeline_fp},
                )
                self._write_outputs(run_dir, cached_final, store)
                store.close()
                return {
                    "status": "ACCEPTED",
                    "run_id": run_id,
                    "report": str(run_dir / "report.json"),
                    "csv": str(run_dir / "revenue_by_zone_payment.csv"),
                    "trace": str(run_dir / "trace.json"),
                    "metrics": cached_final["verification"]["metrics"],
                    "pipeline_fingerprint": pipeline_fp,
                    "llm_usage": cached_final.get(
                        "llm_usage", tracker.summary().model_dump(mode="json")
                    ),
                }

        con = connect()
        profile_json: dict[str, Any] | None = None
        decision: dict[str, Any] | None = None
        repair_attempts = 0
        try:
            load_parquet(con, parquet_path)
            has_zones = load_zone_lookup(con, zone_lookup_path)
            store.event(run_id, "STARTED", "RUN_STARTED", {"month": month, "source": str(parquet_path)})

            # Reuse profile only if both source fingerprint and month match; otherwise recompute.
            old_profile = store.load(run_id, "profile") if resume else None
            old_profile_meta = store.load(run_id, "profile_meta") if resume else None
            runs_row = store.conn.execute("SELECT month FROM runs WHERE run_id=?", (run_id,)).fetchone()
            stored_profile_month = (
                old_profile_meta.get("month")
                if isinstance(old_profile_meta, dict)
                else (runs_row[0] if runs_row else None)
            )
            month_unchanged = stored_profile_month == month
            source_unchanged = bool(
                isinstance(old_profile, dict) and old_profile.get("source_fingerprint") == source_fp
            )
            if source_unchanged and month_unchanged:
                profile = DatasetProfile.model_validate(old_profile)
                store.event(run_id, "PROFILE", "RESUMED_ARTIFACT", {"fingerprint": source_fp, "month": month})
            else:
                if runs_row and runs_row[0] != month:
                    store.conn.execute("UPDATE runs SET month=? WHERE run_id=?", (month, run_id))
                    store.conn.commit()
                profile = self.profiler.run(
                    con,
                    parquet_path,
                    source_fingerprint=source_fp,
                    month=month,
                    tracker=tracker,
                )
                store.save(run_id, "profile", profile.model_dump(mode="json"))
                store.save(
                    run_id,
                    "profile_meta",
                    {"month": month, "source_fingerprint": source_fp},
                )
                store.set_stage(run_id, "PROFILED", source_fingerprint=source_fp)
                store.event(
                    run_id,
                    "PROFILE",
                    "PROFILE_COMPLETED",
                    {"rows": profile.row_count, "columns": len(profile.columns)},
                )
                if old_profile:
                    if not source_unchanged:
                        store.event(run_id, "RESUME", "SOURCE_CHANGED_RECOMPUTED", {})
                    if not month_unchanged:
                        store.event(
                            run_id,
                            "RESUME",
                            "MONTH_CHANGED_RECOMPUTED",
                            {"previous_month": stored_profile_month, "month": month},
                        )
            profile_json = profile.model_dump(mode="json")

            # Reuse drift artifact only when month, source_fingerprint, and contract_fingerprint match.
            old_drift = store.load(run_id, "drift") if resume else None
            drift_unchanged = bool(
                month_unchanged
                and isinstance(old_drift, dict)
                and old_drift.get("month", month) == month
                and old_drift.get("source_fingerprint") == source_fp
                and old_drift.get("contract_fingerprint") == contract_fp
                and isinstance(old_drift.get("decision"), dict)
            )
            if drift_unchanged:
                drift = DriftDecision.model_validate(old_drift["decision"])
                store.event(
                    run_id,
                    "DRIFT",
                    "RESUMED_DRIFT_ARTIFACT",
                    {"schema_fingerprint": drift.schema_fingerprint},
                )
            else:
                drift = self.drift.run(
                    con,
                    profile,
                    self.contract,
                    llm_client=self.llm_client,
                    tracker=tracker,
                )
                store.save(
                    run_id,
                    "drift",
                    {
                        "month": month,
                        "source_fingerprint": source_fp,
                        "contract_fingerprint": contract_fp,
                        "decision": drift.model_dump(mode="json"),
                    },
                )
                store.set_stage(run_id, "DRIFT_CHECKED", schema_fingerprint=drift.schema_fingerprint)
                store.event(run_id, "DRIFT", drift.status, drift.model_dump(mode="json"))
            decision = drift.model_dump(mode="json")

            if drift.status not in ("COMPATIBLE", "ADAPTED"):
                return self._refuse(
                    store,
                    run_id,
                    run_dir,
                    f"Schema drift decision: {drift.status}. {'; '.join(drift.reasons)}",
                    profile_json,
                    decision,
                    tracker=tracker,
                    repair_attempts=repair_attempts,
                    pipeline_fp=pipeline_fp,
                )

            if not has_zones:
                store.event(
                    run_id,
                    "ZONE_LOOKUP",
                    "NOT_PROVIDED",
                    {"note": "Pickup IDs will be used as zone labels"},
                )

            self.builder.prepare_canonical_view(
                con,
                drift.mapping,
                has_zones,
                normalize_float_ints=(drift.status == "ADAPTED"),
                contract=self.contract,
            )
            malformed_pickup = int(
                con.execute(
                    "SELECT COUNT(*) FROM canonical_trips WHERE pickup_location_raw IS NOT NULL AND pickup_location_id IS NULL"
                ).fetchone()[0]
            )
            malformed_amount = int(
                con.execute(
                    "SELECT COUNT(*) FROM canonical_trips WHERE total_amount_raw IS NOT NULL AND total_amount IS NULL"
                ).fetchone()[0]
            )
            if malformed_pickup or malformed_amount:
                return self._refuse(
                    store,
                    run_id,
                    run_dir,
                    f"Unsafe type coercion: {malformed_pickup} non-null pickup IDs and {malformed_amount} non-null amounts could not be normalized",
                    profile_json,
                    decision,
                    tracker=tracker,
                    repair_attempts=repair_attempts,
                    pipeline_fp=pipeline_fp,
                )
            store.set_stage(run_id, "CANONICALIZED")

            # Cache completed query output only when all inputs that affect it are unchanged.
            cached_query = store.load(run_id, "query_output") if resume else None
            if isinstance(cached_query, dict) and cached_query.get("pipeline_fingerprint") == pipeline_fp:
                cached_rows = cached_query.get("rows", [])
                cached_sql = cached_query.get("sql") or self.builder.build_sql()
                store.event(
                    run_id,
                    "QUERY",
                    "RESUMED_ARTIFACT",
                    {"pipeline_fingerprint": pipeline_fp, "groups": len(cached_rows)},
                )
            else:
                cached_rows = None
                cached_sql = None

            max_repairs = max(0, min(int(max_repairs), 2))
            verification = None
            output_rows: list[dict[str, Any]] = []
            sql = cached_sql or self.builder.build_sql()

            for attempt in range(max_repairs + 1):
                try:
                    if attempt == 0 and cached_rows is not None:
                        sql = cached_sql or sql
                        output_rows = cached_rows
                        store.event(
                            run_id,
                            "QUERY",
                            "QUERY_ATTEMPT",
                            {"attempt": attempt, "sql": sql, "cached": True},
                        )
                    else:
                        if attempt == 0:
                            sql, builder_tools = self.builder.generate_sql(
                                con,
                                self.contract,
                                llm_client=self.llm_client,
                                tracker=tracker,
                            )
                            if builder_tools:
                                store.event(
                                    run_id,
                                    "QUERY",
                                    "BUILDER_TOOLS",
                                    {"attempt": attempt, "tool_calls": builder_tools},
                                )
                        store.event(run_id, "QUERY", "QUERY_ATTEMPT", {"attempt": attempt, "sql": sql})
                        output_rows = self.builder.execute(con, sql)
                        if attempt == 0:
                            store.save(
                                run_id,
                                "query_output",
                                {"pipeline_fingerprint": pipeline_fp, "sql": sql, "rows": output_rows},
                            )
                            store.event(
                                run_id,
                                "QUERY",
                                "QUERY_OUTPUT_CHECKPOINTED",
                                {"groups": len(output_rows)},
                            )

                    verification = self.verifier.run(
                        con,
                        output_rows,
                        self.contract,
                        has_zones,
                        adapted_mapping=(drift.mapping if drift.status == "ADAPTED" else None),
                        month=month,
                        llm_client=self.llm_client,
                        tracker=tracker,
                    )
                except BudgetExceededError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    store.event(run_id, "QUERY", "EXECUTION_ERROR", {"attempt": attempt, "error": str(exc)})
                    verification = None
                    if attempt >= max_repairs:
                        return self._refuse(
                            store,
                            run_id,
                            run_dir,
                            f"Query execution failed after {attempt + 1} attempt(s): {exc}",
                            profile_json,
                            decision,
                            tracker=tracker,
                            repair_attempts=repair_attempts,
                            pipeline_fp=pipeline_fp,
                        )
                    feedback = [f"Query execution failed: {exc}"]
                    repair_attempts += 1
                    sql, repair_tools = self.builder.repair(
                        con,
                        drift.mapping,
                        has_zones,
                        feedback,
                        llm_client=self.llm_client,
                        tracker=tracker,
                        contract=self.contract,
                    )
                    store.set_stage(run_id, "REPAIRING", repair_attempts=repair_attempts)
                    store.event(
                        run_id,
                        "REPAIR",
                        "BUILDER_REBUILT_CANONICAL_PLAN",
                        {"attempt": attempt + 1, "feedback": feedback, "tool_calls": repair_tools},
                    )
                    continue

                store.save(run_id, f"verification_attempt_{attempt}", verification.model_dump(mode="json"))
                store.event(
                    run_id,
                    "VERIFY",
                    verification.status,
                    {
                        "attempt": attempt,
                        "errors": verification.errors,
                        "metrics": verification.metrics,
                        "tool_calls": verification.tool_calls,
                        "audit_summary": verification.audit_summary,
                    },
                )
                if verification.status == "ACCEPTED":
                    break
                if attempt < max_repairs:
                    repair_attempts += 1
                    store.event(
                        run_id,
                        "REPAIR",
                        "REPAIR_REQUESTED",
                        {"attempt": attempt + 1, "feedback": verification.errors},
                    )
                    sql, repair_tools = self.builder.repair(
                        con,
                        drift.mapping,
                        has_zones,
                        verification.errors,
                        llm_client=self.llm_client,
                        tracker=tracker,
                        contract=self.contract,
                    )
                    store.set_stage(run_id, "REPAIRING", repair_attempts=repair_attempts)
                    store.event(
                        run_id,
                        "REPAIR",
                        "BUILDER_REBUILT_CANONICAL_PLAN",
                        {"attempt": attempt + 1, "tool_calls": repair_tools},
                    )

            if not verification or verification.status != "ACCEPTED":
                reason = "Verifier rejected output after bounded repair attempts: " + "; ".join(
                    verification.errors if verification else ["No verification result"]
                )
                return self._refuse(
                    store,
                    run_id,
                    run_dir,
                    reason,
                    profile_json,
                    decision,
                    tracker=tracker,
                    repair_attempts=repair_attempts,
                    pipeline_fp=pipeline_fp,
                )

            usage = tracker.summary().model_dump(mode="json")
            report = {
                "status": "ACCEPTED",
                "run_id": run_id,
                "month": month,
                "contract_version": self.contract.get("contract_version"),
                "revenue_definition": self.contract.get("revenue_definition"),
                "currency": self.contract.get("currency"),
                "source_fingerprint": source_fp,
                "schema_fingerprint": drift.schema_fingerprint,
                "zone_lookup_fingerprint": zone_fp,
                "contract_fingerprint": contract_fp,
                "pipeline_fingerprint": pipeline_fp,
                "schema_mapping": drift.mapping,
                "drift_decision": decision,
                "zone_lookup_used": has_zones,
                "profile": profile_json,
                "generated_sql": sql,
                "verification": verification.model_dump(mode="json"),
                "llm_usage": usage,
                "repair_attempts": repair_attempts,
                "rows": output_rows,
                "generated_at": datetime.now(UTC).isoformat(),
            }
            store.save(run_id, "final_report", report)
            store.set_stage(
                run_id,
                "COMPLETED",
                status="ACCEPTED",
                repair_attempts=repair_attempts,
                step_count=usage["steps_used"],
                total_tokens=usage["total_tokens"],
                total_cost_usd=usage["estimated_cost_usd"],
            )
            store.event(
                run_id,
                "PUBLISH",
                "REPORT_ACCEPTED",
                {
                    "groups": len(output_rows),
                    "revenue_usd": verification.metrics["revenue_usd"],
                    "llm_usage": usage,
                },
            )
            self._write_outputs(run_dir, report, store)
            return {
                "status": "ACCEPTED",
                "run_id": run_id,
                "report": str(run_dir / "report.json"),
                "csv": str(run_dir / "revenue_by_zone_payment.csv"),
                "trace": str(run_dir / "trace.json"),
                "metrics": verification.metrics,
                "pipeline_fingerprint": pipeline_fp,
                "llm_usage": usage,
            }
        except BudgetExceededError as exc:
            return self._refuse(
                store,
                run_id,
                run_dir,
                f"Budget exceeded: {exc}",
                profile_json,
                decision,
                tracker=tracker,
                repair_attempts=repair_attempts,
                pipeline_fp=pipeline_fp,
            )
        finally:
            con.close()
            store.close()

    def _refuse(
        self,
        store: RunStore,
        run_id: str,
        run_dir: Path,
        reason: str,
        profile: dict[str, Any] | None,
        drift: dict[str, Any] | None,
        tracker: BudgetTracker | None = None,
        repair_attempts: int = 0,
        pipeline_fp: str | None = None,
    ) -> dict[str, Any]:
        usage = tracker.summary().model_dump(mode="json") if tracker else None
        result: dict[str, Any] = {
            "status": "REFUSED",
            "run_id": run_id,
            "refusal_reason": reason,
            "profile": profile,
            "drift": drift,
            "repair_attempts": repair_attempts,
            "generated_at": datetime.now(UTC).isoformat(),
        }
        if pipeline_fp is not None:
            result["pipeline_fingerprint"] = pipeline_fp
        if usage is not None:
            result["llm_usage"] = usage

        store.save(run_id, "refusal", result)
        store.set_stage(
            run_id,
            "REFUSED",
            status="REFUSED",
            refusal_reason=reason,
            repair_attempts=repair_attempts,
            step_count=(usage["steps_used"] if usage else 0),
            total_tokens=(usage["total_tokens"] if usage else 0),
            total_cost_usd=(usage["estimated_cost_usd"] if usage else 0.0),
        )
        store.event(run_id, "REFUSAL", "REPORT_REFUSED", {"reason": reason, "llm_usage": usage})
        self._write_outputs(run_dir, result, store)
        ret: dict[str, Any] = {
            "status": "REFUSED",
            "run_id": run_id,
            "reason": reason,
            "report": str(run_dir / "report.json"),
            "trace": str(run_dir / "trace.json"),
        }
        if pipeline_fp is not None:
            ret["pipeline_fingerprint"] = pipeline_fp
        if usage is not None:
            ret["llm_usage"] = usage
        return ret

    def _write_outputs(self, run_dir: Path, report: dict[str, Any], store: RunStore) -> None:
        (run_dir / "report.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        events = store.events(report["run_id"])
        trace = [
            {"stage": e[0], "event": e[1], "payload": json.loads(e[2]), "timestamp": e[3]}
            for e in events
        ]
        (run_dir / "trace.json").write_text(json.dumps(trace, indent=2, default=str), encoding="utf-8")
        if report.get("status") == "REFUSED":
            (run_dir / "revenue_by_zone_payment.csv").unlink(missing_ok=True)
            return
        rows = report.get("rows", [])
        if rows:
            with (run_dir / "revenue_by_zone_payment.csv").open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                writer.writeheader()
                writer.writerows(rows)
        else:
            (run_dir / "revenue_by_zone_payment.csv").write_text(
                "pickup_borough,pickup_zone,payment_type,revenue_usd,trip_count\n",
                encoding="utf-8",
            )
