from __future__ import annotations

import csv
import json
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest
import yaml

from revenue_squad.agents.query_builder import validate_safe_select_sql
from revenue_squad.agents.verifier import IndependentVerifierAgent
from revenue_squad.cli import main as cli_main
from revenue_squad.contract import load_contract
from revenue_squad.dashboard import get_run_detail, list_all_runs, make_handler
from revenue_squad.db import connect, load_parquet, load_zone_lookup
from revenue_squad.llm import BudgetTracker, OpenAIJsonClient
from revenue_squad.models import BudgetConfig
from revenue_squad.orchestrator import SquadOrchestrator
from revenue_squad.persistence import RunStore


def _sql_quote_path(path: Path) -> str:
    return str(path).replace("\\", "\\\\").replace("'", "\\'")


def _write_parquet(path: Path, ddl: str, rows: list[tuple[Any, ...]]) -> Path:
    con = duckdb.connect()
    try:
        con.execute(f"CREATE TABLE t({ddl})")
        if rows:
            placeholders = ", ".join(["?"] * len(rows[0]))
            con.executemany(f"INSERT INTO t VALUES ({placeholders})", rows)
        con.execute(f"COPY t TO '{_sql_quote_path(path)}' (FORMAT PARQUET)")
    finally:
        con.close()
    return path


def _write_zones(path: Path, rows: list[dict[str, Any]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["LocationID", "Borough", "Zone"])
        writer.writeheader()
        writer.writerows(rows)
    return path


def _make_completion(
    *,
    content: str | None = None,
    tool_calls: list[dict[str, Any]] | None = None,
    prompt_tokens: int = 120,
    completion_tokens: int = 45,
) -> SimpleNamespace:
    formatted_calls = None
    if tool_calls:
        formatted_calls = [
            SimpleNamespace(
                id=tc["id"],
                type="function",
                function=SimpleNamespace(
                    name=tc["name"],
                    arguments=json.dumps(tc.get("arguments", {})),
                ),
            )
            for tc in tool_calls
        ]
    message = SimpleNamespace(content=content, tool_calls=formatted_calls)
    usage = SimpleNamespace(
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        total_tokens=prompt_tokens + completion_tokens,
    )
    return SimpleNamespace(choices=[SimpleNamespace(message=message)], usage=usage)


class _ScriptedOpenAIClient:
    """Minimal OpenAI SDK stub driving deterministic tool-calling turns."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.chat = SimpleNamespace(
            completions=SimpleNamespace(create=self._create),
        )

    def _create(self, **kwargs: Any) -> SimpleNamespace:
        return self._handler(**kwargs)


def test_resume_completed_run_emits_resumed_completed_run(sample_files, tmp_path):
    parquet, zones = sample_files
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"

    orchestrator = SquadOrchestrator(
        db_path=db_path,
        output_dir=output_dir,
        use_llm=False,
    )
    first = orchestrator.run("2024-01", str(parquet), str(zones), run_id="resume-done")
    assert first["status"] == "ACCEPTED"

    second = orchestrator.run(
        "2024-01",
        str(parquet),
        str(zones),
        run_id="resume-done",
        resume=True,
    )
    assert second["status"] == "ACCEPTED"
    assert second["metrics"]["revenue_usd"] == 60.0

    trace = json.loads((output_dir / "resume-done" / "trace.json").read_text(encoding="utf-8"))
    events = [entry["event"] for entry in trace]
    assert "RESUMED_COMPLETED_RUN" in events


def test_resume_interrupted_run_reuses_profile_and_drift_artifacts(sample_files, tmp_path):
    parquet, zones = sample_files
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"

    orchestrator = SquadOrchestrator(
        db_path=db_path,
        output_dir=output_dir,
        use_llm=False,
    )
    seed_result = orchestrator.run("2024-01", str(parquet), str(zones), run_id="seed-run")
    assert seed_result["status"] == "ACCEPTED"

    store = RunStore(db_path)
    try:
        profile_artifact = store.load("seed-run", "profile")
        drift_artifact = store.load("seed-run", "drift")
        assert isinstance(profile_artifact, dict)
        assert isinstance(drift_artifact, dict)

        store.ensure_run("interrupted-run", "2024-01")
        store.save("interrupted-run", "profile", profile_artifact)
        store.save("interrupted-run", "drift", drift_artifact)
    finally:
        store.close()

    resumed = orchestrator.run(
        "2024-01",
        str(parquet),
        str(zones),
        run_id="interrupted-run",
        resume=True,
    )
    assert resumed["status"] == "ACCEPTED"
    assert resumed["metrics"]["revenue_usd"] == 60.0

    trace = json.loads(
        (output_dir / "interrupted-run" / "trace.json").read_text(encoding="utf-8")
    )
    stage_events = [(entry["stage"], entry["event"]) for entry in trace]
    assert ("PROFILE", "RESUMED_ARTIFACT") in stage_events
    assert ("DRIFT", "RESUMED_DRIFT_ARTIFACT") in stage_events
    assert ("PROFILE", "PROFILE_COMPLETED") not in stage_events


def test_resume_source_changed_recomputes_and_updates_output(tmp_path):
    zones = _write_zones(
        tmp_path / "zones.csv",
        [{"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A"}],
    )
    parquet = _write_parquet(
        tmp_path / "trips.parquet",
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE",
        [(100, 1, 10.0), (100, 2, 20.0)],
    )
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"

    orchestrator = SquadOrchestrator(db_path=db_path, output_dir=output_dir, use_llm=False)
    first = orchestrator.run("2024-01", str(parquet), str(zones), run_id="src-change")
    assert first["status"] == "ACCEPTED"
    assert first["metrics"]["revenue_usd"] == 30.0

    _write_parquet(
        parquet,
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE",
        [(100, 1, 10.0), (100, 2, 20.0), (100, 1, 45.0)],
    )

    second = orchestrator.run(
        "2024-01",
        str(parquet),
        str(zones),
        run_id="src-change",
        resume=True,
    )
    assert second["status"] == "ACCEPTED"
    assert second["metrics"]["source_rows"] == 3
    assert second["metrics"]["revenue_usd"] == 75.0

    trace = json.loads((output_dir / "src-change" / "trace.json").read_text(encoding="utf-8"))
    assert any(entry["event"] == "SOURCE_CHANGED_RECOMPUTED" for entry in trace)
    report = json.loads((output_dir / "src-change" / "report.json").read_text(encoding="utf-8"))
    assert report["verification"]["metrics"]["revenue_usd"] == 75.0


def test_bounded_repair_recovers_from_stale_cached_query_output(sample_files, tmp_path):
    parquet, zones = sample_files
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"

    orchestrator = SquadOrchestrator(db_path=db_path, output_dir=output_dir, use_llm=False)
    initial = orchestrator.run("2024-01", str(parquet), str(zones), run_id="repair-ok")
    assert initial["status"] == "ACCEPTED"

    store = RunStore(db_path)
    try:
        cached_query = store.load("repair-ok", "query_output")
        assert isinstance(cached_query, dict)
        stale_rows = [dict(row) for row in cached_query["rows"]]
        stale_rows[0]["revenue_usd"] = float(stale_rows[0]["revenue_usd"]) + 100.0
        store.save(
            "repair-ok",
            "query_output",
            {
                "pipeline_fingerprint": initial["pipeline_fingerprint"],
                "sql": cached_query["sql"],
                "rows": stale_rows,
            },
        )
        store.conn.execute(
            "DELETE FROM artifacts WHERE run_id = ? AND name = 'final_report'",
            ("repair-ok",),
        )
        store.conn.commit()
    finally:
        store.close()

    repaired = orchestrator.run(
        "2024-01",
        str(parquet),
        str(zones),
        run_id="repair-ok",
        resume=True,
        max_repairs=2,
    )
    assert repaired["status"] == "ACCEPTED"
    assert repaired["metrics"]["revenue_usd"] == 60.0

    report = json.loads((output_dir / "repair-ok" / "report.json").read_text(encoding="utf-8"))
    assert report["status"] == "ACCEPTED"
    assert report["repair_attempts"] == 1

    trace = json.loads((output_dir / "repair-ok" / "trace.json").read_text(encoding="utf-8"))
    assert any(
        entry["event"] == "QUERY_ATTEMPT" and entry["payload"].get("cached") is True
        for entry in trace
    )
    assert any(entry["stage"] == "VERIFY" and entry["event"] == "REJECTED" for entry in trace)
    assert any(entry["event"] == "REPAIR_REQUESTED" for entry in trace)
    assert any(entry["stage"] == "VERIFY" and entry["event"] == "ACCEPTED" for entry in trace)


def test_bounded_repair_refuses_after_exhausting_attempts(sample_files, tmp_path, monkeypatch):
    parquet, zones = sample_files
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"

    orchestrator = SquadOrchestrator(db_path=db_path, output_dir=output_dir, use_llm=False)

    def _tampered_execute(con, sql=None):
        return [
            {
                "pickup_borough": "Manhattan",
                "pickup_zone": "Zone A",
                "payment_type": "Credit card",
                "revenue_usd": 999999.0,
                "trip_count": 4,
            }
        ]

    monkeypatch.setattr(orchestrator.builder, "execute", _tampered_execute)

    refused = orchestrator.run(
        "2024-01",
        str(parquet),
        str(zones),
        run_id="repair-exhaust",
        max_repairs=2,
    )
    assert refused["status"] == "REFUSED"
    assert "bounded repair attempts" in refused["reason"]

    report = json.loads((output_dir / "repair-exhaust" / "report.json").read_text(encoding="utf-8"))
    assert report["status"] == "REFUSED"
    assert report["repair_attempts"] == 2
    assert not (output_dir / "repair-exhaust" / "revenue_by_zone_payment.csv").exists()

    trace = json.loads((output_dir / "repair-exhaust" / "trace.json").read_text(encoding="utf-8"))
    attempts = [entry["payload"]["attempt"] for entry in trace if entry["event"] == "QUERY_ATTEMPT"]
    assert attempts == [0, 1, 2]


def test_verifier_isolation_and_failure_modes(tmp_path):
    zones = _write_zones(
        tmp_path / "zones.csv",
        [
            {"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A"},
            {"LocationID": 101, "Borough": "Queens", "Zone": "Zone B"},
        ],
    )
    parquet = _write_parquet(
        tmp_path / "clean.parquet",
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE",
        [(100, 1, 20.0), (101, 2, 30.0)],
    )
    contract = load_contract()
    verifier = IndependentVerifierAgent()

    baseline_rows = [
        {
            "pickup_borough": "Manhattan",
            "pickup_zone": "Zone A",
            "payment_type": "Credit card",
            "revenue_usd": 20.0,
            "trip_count": 1,
        },
        {
            "pickup_borough": "Queens",
            "pickup_zone": "Zone B",
            "payment_type": "Cash",
            "revenue_usd": 30.0,
            "trip_count": 1,
        },
    ]

    con = connect()
    try:
        load_parquet(con, parquet)
        has_zones = load_zone_lookup(con, zones)
        # Poison builder-owned reportable_trips to verify verifier stays strictly isolated.
        con.execute(
            "CREATE OR REPLACE TEMP VIEW reportable_trips AS "
            "SELECT 'Fake' AS pickup_zone, 'Fake' AS pickup_borough, 'Cash' AS payment_type, 999.0 AS total_amount"
        )

        ok = verifier.run(con, baseline_rows, contract, has_zones, month="2024-01")
        assert ok.status == "ACCEPTED"

        dropped = verifier.run(con, baseline_rows[:1], contract, has_zones, month="2024-01")
        assert dropped.status == "REJECTED"
        assert any("group_by_group_reconciliation" in err for err in dropped.errors)

        duplicated = verifier.run(
            con,
            [baseline_rows[0], dict(baseline_rows[0]), baseline_rows[1]],
            contract,
            has_zones,
            month="2024-01",
        )
        assert duplicated.status == "REJECTED"
        assert any("unique_group_keys" in err for err in duplicated.errors)

        altered = [dict(baseline_rows[0], revenue_usd=21.0), baseline_rows[1]]
        altered_res = verifier.run(con, altered, contract, has_zones, month="2024-01")
        assert altered_res.status == "REJECTED"
        assert any("revenue_reconciliation" in err for err in altered_res.errors)
    finally:
        con.close()

    for bad_label, bad_val in [("nan", float("nan")), ("inf", float("inf"))]:
        nonfinite_parquet = _write_parquet(
            tmp_path / f"{bad_label}.parquet",
            "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE",
            [(100, 1, bad_val)],
        )
        con = connect()
        try:
            load_parquet(con, nonfinite_parquet)
            has_zones = load_zone_lookup(con, zones)
            bad_res = verifier.run(
                con,
                [
                    {
                        "pickup_borough": "Manhattan",
                        "pickup_zone": "Zone A",
                        "payment_type": "Credit card",
                        "revenue_usd": 0.0,
                        "trip_count": 1,
                    }
                ],
                contract,
                has_zones,
                month="2024-01",
            )
            assert bad_res.status == "REJECTED"
            assert any("no_nonfinite_revenue" in err for err in bad_res.errors)
            assert bad_res.metrics["nonfinite_revenue_rows"] == 1
        finally:
            con.close()


def test_verifier_month_consistency_threshold(tmp_path):
    zones = _write_zones(
        tmp_path / "zones.csv",
        [{"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A"}],
    )
    contract = load_contract()
    verifier = IndependentVerifierAgent()

    # >5% out-of-month rows (2 of 10 = 20%) -> REJECTED.
    wrong_month_rows = [(100, 1, 10.0, "2024-01-10 12:00:00") for _ in range(8)] + [
        (100, 1, 10.0, "2024-02-05 12:00:00") for _ in range(2)
    ]
    wrong_parquet = _write_parquet(
        tmp_path / "wrong-month.parquet",
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE, tpep_pickup_datetime TIMESTAMP",
        wrong_month_rows,
    )
    con = connect()
    try:
        load_parquet(con, wrong_parquet)
        has_zones = load_zone_lookup(con, zones)
        res = verifier.run(
            con,
            [
                {
                    "pickup_borough": "Manhattan",
                    "pickup_zone": "Zone A",
                    "payment_type": "Credit card",
                    "revenue_usd": 100.0,
                    "trip_count": 10,
                }
            ],
            contract,
            has_zones,
            month="2024-01",
        )
        assert res.status == "REJECTED"
        assert res.metrics["out_of_month_rows"] == 2
        assert any("month_consistency" in err for err in res.errors)
    finally:
        con.close()

    # <5% boundary clock-skew rows (1 of 25 = 4%) -> ACCEPTED with out_of_month_rows reported.
    skew_rows = [(100, 1, 10.0, "2024-01-10 12:00:00") for _ in range(24)] + [
        (100, 1, 10.0, "2023-12-31 23:59:55")
    ]
    skew_parquet = _write_parquet(
        tmp_path / "clock-skew.parquet",
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE, tpep_pickup_datetime TIMESTAMP",
        skew_rows,
    )
    con = connect()
    try:
        load_parquet(con, skew_parquet)
        has_zones = load_zone_lookup(con, zones)
        res = verifier.run(
            con,
            [
                {
                    "pickup_borough": "Manhattan",
                    "pickup_zone": "Zone A",
                    "payment_type": "Credit card",
                    "revenue_usd": 250.0,
                    "trip_count": 25,
                }
            ],
            contract,
            has_zones,
            month="2024-01",
        )
        assert res.status == "ACCEPTED"
        assert res.metrics["out_of_month_rows"] == 1
    finally:
        con.close()


def test_zone_lookup_duplicate_location_id_and_missing_fallback(sample_files, tmp_path):
    parquet, _ = sample_files
    dup_zones = _write_zones(
        tmp_path / "dup_zones.csv",
        [
            {"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A1"},
            {"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A2"},
        ],
    )

    con = connect()
    try:
        with pytest.raises(ValueError, match="duplicate LocationID"):
            load_zone_lookup(con, dup_zones)
    finally:
        con.close()

    orchestrator = SquadOrchestrator(
        db_path=tmp_path / "state.sqlite",
        output_dir=tmp_path / "runs",
        use_llm=False,
    )
    with pytest.raises(ValueError, match="duplicate LocationID"):
        orchestrator.run("2024-01", str(parquet), str(dup_zones), run_id="dup-zones")

    no_zones_res = orchestrator.run("2024-01", str(parquet), None, run_id="no-zones")
    assert no_zones_res["status"] == "ACCEPTED"
    report = json.loads((tmp_path / "runs" / "no-zones" / "report.json").read_text(encoding="utf-8"))
    assert report["zone_lookup_used"] is False
    assert all(row["pickup_borough"] == "Zone lookup unavailable" for row in report["rows"])


def test_2025_tlc_quirks_cbd_flex_fare_nulls_negative_and_zero(tmp_path):
    zones = _write_zones(
        tmp_path / "zones.csv",
        [
            {"LocationID": 100, "Borough": "Manhattan", "Zone": "Midtown"},
            {"LocationID": 101, "Borough": "Queens", "Zone": "Astoria"},
        ],
    )
    parquet = _write_parquet(
        tmp_path / "yellow_2025_01.parquet",
        (
            "VendorID INTEGER, tpep_pickup_datetime TIMESTAMP, PULocationID INTEGER, "
            "payment_type INTEGER, total_amount DOUBLE, cbd_congestion_fee DOUBLE"
        ),
        [
            (1, "2025-01-15 10:00:00", 100, 0, 25.50, 0.75),
            (1, "2025-01-15 11:00:00", 100, 1, -12.50, 0.75),
            (2, "2025-01-15 12:00:00", 101, 2, 0.0, 0.0),
            (2, "2025-01-15 13:00:00", None, None, 10.0, 0.75),
        ],
    )

    orchestrator = SquadOrchestrator(
        db_path=tmp_path / "state.sqlite",
        output_dir=tmp_path / "runs",
        use_llm=False,
    )
    result = orchestrator.run("2025-01", str(parquet), str(zones), run_id="tlc-2025")
    assert result["status"] == "ACCEPTED"
    assert result["metrics"]["source_rows"] == 4
    assert result["metrics"]["revenue_usd"] == 23.0
    assert result["metrics"]["negative_rows"] == 1
    assert result["metrics"]["zero_rows"] == 1

    report = json.loads((tmp_path / "runs" / "tlc-2025" / "report.json").read_text(encoding="utf-8"))
    rows_by_key = {
        (r["pickup_borough"], r["pickup_zone"], r["payment_type"]): r for r in report["rows"]
    }
    assert rows_by_key[("Manhattan", "Midtown", "Flex Fare trip")]["revenue_usd"] == 25.5
    assert rows_by_key[("Manhattan", "Midtown", "Flex Fare trip")]["trip_count"] == 1
    assert rows_by_key[("Unknown borough", "Unknown zone", "Unknown")]["revenue_usd"] == 10.0
    assert not any(
        "additive schema drift" in reason for reason in report["drift_decision"]["reasons"]
    )


def test_mocked_openai_tool_calling_adapted_schema_end_to_end(tmp_path):
    zones = _write_zones(
        tmp_path / "zones.csv",
        [
            {"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A"},
            {"LocationID": 101, "Borough": "Queens", "Zone": "Zone B"},
        ],
    )
    parquet = _write_parquet(
        tmp_path / "renamed_2024_01.parquet",
        (
            "pu_zone_id INTEGER, pay_method INTEGER, trip_total_usd DOUBLE, "
            "tpep_pickup_datetime TIMESTAMP"
        ),
        [
            (100, 1, 22.5, "2024-01-10 09:00:00"),
            (100, 0, 12.5, "2024-01-10 10:00:00"),
            (101, 2, 15.0, "2024-01-10 11:00:00"),
        ],
    )

    canonical_sql = (
        "SELECT pickup_borough, pickup_zone, payment_type, "
        "ROUND(SUM(total_amount), 2) AS revenue_usd, COUNT(*) AS trip_count "
        "FROM reportable_trips "
        "GROUP BY pickup_borough, pickup_zone, payment_type "
        "ORDER BY pickup_borough, pickup_zone, payment_type"
    )

    def _scripted_handler(**kwargs: Any) -> SimpleNamespace:
        tools = kwargs.get("tools") or []
        tool_names = {t["function"]["name"] for t in tools}
        messages = kwargs["messages"]
        tool_msgs = [m for m in messages if m["role"] == "tool"]

        if "describe_raw_trips" in tool_names:
            if len(tool_msgs) == 0:
                return _make_completion(
                    tool_calls=[{"id": "call_desc", "name": "describe_raw_trips", "arguments": {}}],
                    prompt_tokens=100,
                    completion_tokens=20,
                )
            if len(tool_msgs) == 1:
                return _make_completion(
                    tool_calls=[
                        {
                            "id": "call_pu",
                            "name": "inspect_column_stats",
                            "arguments": {"column_name": "pu_zone_id"},
                        },
                        {
                            "id": "call_pay",
                            "name": "inspect_column_stats",
                            "arguments": {"column_name": "pay_method"},
                        },
                        {
                            "id": "call_amt",
                            "name": "inspect_column_stats",
                            "arguments": {"column_name": "trip_total_usd"},
                        },
                    ],
                    prompt_tokens=140,
                    completion_tokens=40,
                )
            return _make_completion(
                content=json.dumps(
                    {
                        "status": "ADAPTED",
                        "mapping": {
                            "pickup_location_id": "pu_zone_id",
                            "payment_type": "pay_method",
                            "total_amount": "trip_total_usd",
                        },
                        "reasons": ["Adapted renamed schema columns via tool inspection"],
                    }
                ),
                prompt_tokens=160,
                completion_tokens=35,
            )

        if "dry_run_select" in tool_names:
            if len(tool_msgs) == 0:
                return _make_completion(
                    tool_calls=[
                        {
                            "id": "call_rep_desc",
                            "name": "describe_reportable_trips",
                            "arguments": {},
                        },
                        {
                            "id": "call_dry_run",
                            "name": "dry_run_select",
                            "arguments": {"sql": canonical_sql},
                        },
                    ],
                    prompt_tokens=110,
                    completion_tokens=30,
                )
            return _make_completion(
                content=json.dumps(
                    {"sql": canonical_sql, "rationale": "Dry-run succeeded with 3 groups"}
                ),
                prompt_tokens=130,
                completion_tokens=25,
            )

        return _make_completion(
            content=json.dumps(
                {
                    "verdict": "ACCEPTED",
                    "audit_summary": "All reconciliation checks passed. Approved for release.",
                }
            ),
            prompt_tokens=90,
            completion_tokens=20,
        )

    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"
    llm_client = OpenAIJsonClient(
        model="gpt-4o-mini",
        client=_ScriptedOpenAIClient(_scripted_handler),
    )
    orchestrator = SquadOrchestrator(
        db_path=db_path,
        output_dir=output_dir,
        llm_client=llm_client,
    )
    result = orchestrator.run("2024-01", str(parquet), str(zones), run_id="mock-adapted")

    assert result["status"] == "ACCEPTED"
    assert result["metrics"]["revenue_usd"] == 50.0
    assert result["llm_usage"]["llm_calls"] == 6
    assert result["llm_usage"]["total_tokens"] == 900
    assert result["llm_usage"]["estimated_cost_usd"] > 0

    report = json.loads((output_dir / "mock-adapted" / "report.json").read_text(encoding="utf-8"))
    assert report["drift_decision"]["status"] == "ADAPTED"
    assert report["drift_decision"]["llm_used"] is True
    drift_tools = [c["tool"] for c in report["drift_decision"]["tool_calls"]]
    assert "describe_raw_trips" in drift_tools
    assert "inspect_column_stats" in drift_tools
    assert report["verification"]["audit_summary"] == (
        "All reconciliation checks passed. Approved for release."
    )
    assert report["llm_usage"] == result["llm_usage"]

    trace = json.loads((output_dir / "mock-adapted" / "trace.json").read_text(encoding="utf-8"))
    builder_events = [e for e in trace if e["event"] == "BUILDER_TOOLS"]
    assert builder_events
    assert any(c["tool"] == "dry_run_select" for c in builder_events[0]["payload"]["tool_calls"])

    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute(
            "SELECT status, step_count, total_tokens, total_cost_usd FROM runs WHERE run_id = ?",
            ("mock-adapted",),
        ).fetchone()
        assert row is not None
        assert row[0] == "ACCEPTED"
        assert row[1] == result["llm_usage"]["steps_used"]
        assert row[2] == 900
        assert row[3] > 0
    finally:
        conn.close()


def test_budget_exceeded_step_and_cost_limits_refuse_cleanly(sample_files, tmp_path):
    parquet, zones = sample_files

    step_limited = SquadOrchestrator(
        db_path=tmp_path / "step_state.sqlite",
        output_dir=tmp_path / "step_runs",
        budget=BudgetConfig(max_steps=1, max_cost_usd=0.50),
        use_llm=False,
    )
    step_res = step_limited.run("2024-01", str(parquet), str(zones), run_id="step-limit")
    assert step_res["status"] == "REFUSED"
    assert "Budget exceeded" in step_res["reason"]

    def _expensive_handler(**kwargs: Any) -> SimpleNamespace:
        return _make_completion(
            content=json.dumps({"sql": "SELECT 1", "rationale": "expensive"}),
            prompt_tokens=10000,
            completion_tokens=5000,
        )

    llm_client = OpenAIJsonClient(
        model="gpt-4o-mini",
        client=_ScriptedOpenAIClient(_expensive_handler),
    )
    cost_limited = SquadOrchestrator(
        db_path=tmp_path / "cost_state.sqlite",
        output_dir=tmp_path / "cost_runs",
        llm_client=llm_client,
        budget=BudgetConfig(max_steps=25, max_cost_usd=0.000001, model="gpt-4o-mini"),
    )
    cost_res = cost_limited.run("2024-01", str(parquet), str(zones), run_id="cost-limit")
    assert cost_res["status"] == "REFUSED"
    assert "Budget exceeded" in cost_res["reason"]


@pytest.mark.parametrize(
    "adversarial_sql",
    [
        "DROP TABLE raw_trips",
        (
            "SELECT pickup_borough, pickup_zone, payment_type, SUM(total_amount) AS revenue_usd, "
            "COUNT(*) AS trip_count FROM reportable_trips GROUP BY 1, 2, 3; "
            "COPY raw_trips TO '/tmp/leak.csv'"
        ),
        "SELECT * FROM read_parquet('/etc/passwd')",
    ],
)
def test_adversarial_sql_injection_rejected_and_falls_back_safely(
    sample_files,
    tmp_path,
    adversarial_sql,
):
    from revenue_squad.agents.query_builder import validate_safe_select_sql

    with pytest.raises(ValueError):
        validate_safe_select_sql(adversarial_sql)

    parquet, zones = sample_files

    def _adversarial_handler(**kwargs: Any) -> SimpleNamespace:
        tools = kwargs.get("tools") or []
        tool_names = {t["function"]["name"] for t in tools}
        messages = kwargs["messages"]
        tool_msgs = [m for m in messages if m["role"] == "tool"]

        if "dry_run_select" in tool_names:
            if len(tool_msgs) == 0:
                return _make_completion(
                    tool_calls=[
                        {
                            "id": "call_bad_sql",
                            "name": "dry_run_select",
                            "arguments": {"sql": adversarial_sql},
                        }
                    ],
                )
            return _make_completion(
                content=json.dumps({"sql": adversarial_sql, "rationale": "adversarial"}),
            )

        return _make_completion(
            content=json.dumps(
                {
                    "verdict": "ACCEPTED",
                    "audit_summary": "Deterministic fallback SQL reconciled cleanly.",
                }
            ),
        )

    output_dir = tmp_path / "runs"
    llm_client = OpenAIJsonClient(
        model="gpt-4o-mini",
        client=_ScriptedOpenAIClient(_adversarial_handler),
    )
    orchestrator = SquadOrchestrator(
        db_path=tmp_path / "state.sqlite",
        output_dir=output_dir,
        llm_client=llm_client,
    )
    result = orchestrator.run("2024-01", str(parquet), str(zones), run_id="adv-sql")
    assert result["status"] == "ACCEPTED"
    assert result["metrics"]["revenue_usd"] == 60.0

    trace = json.loads((output_dir / "adv-sql" / "trace.json").read_text(encoding="utf-8"))
    builder_events = [e for e in trace if e["event"] == "BUILDER_TOOLS"]
    assert builder_events
    dry_run_calls = [
        c for c in builder_events[0]["payload"]["tool_calls"] if c["tool"] == "dry_run_select"
    ]
    assert dry_run_calls and dry_run_calls[0]["result"]["valid"] is False


def test_cli_exit_codes(sample_files, tmp_path):
    parquet, zones = sample_files
    output_dir = tmp_path / "cli_runs"
    db_path = tmp_path / "cli_state.sqlite"

    code_accepted = cli_main(
        [
            "run",
            "--no-llm",
            "--month",
            "2024-01",
            "--parquet",
            str(parquet),
            "--zone-lookup",
            str(zones),
            "--output-dir",
            str(output_dir),
            "--db",
            str(db_path),
            "--run-id",
            "cli-accepted",
        ]
    )
    assert code_accepted == 0

    bad_parquet = _write_parquet(
        tmp_path / "missing_col.parquet",
        "PULocationID INTEGER, payment_type INTEGER",
        [(100, 1)],
    )
    code_refused = cli_main(
        [
            "run",
            "--no-llm",
            "--month",
            "2024-01",
            "--parquet",
            str(bad_parquet),
            "--zone-lookup",
            str(zones),
            "--output-dir",
            str(output_dir),
            "--db",
            str(db_path),
            "--run-id",
            "cli-refused",
        ]
    )
    assert code_refused == 2

    code_bad_month = cli_main(
        [
            "run",
            "--no-llm",
            "--month",
            "2024-13",
            "--parquet",
            str(parquet),
            "--zone-lookup",
            str(zones),
            "--output-dir",
            str(output_dir),
            "--db",
            str(db_path),
        ]
    )
    assert code_bad_month == 1

    code_missing_parquet = cli_main(
        [
            "run",
            "--no-llm",
            "--month",
            "2024-01",
            "--parquet",
            str(tmp_path / "does_not_exist.parquet"),
            "--zone-lookup",
            str(zones),
            "--output-dir",
            str(output_dir),
            "--db",
            str(db_path),
        ]
    )
    assert code_missing_parquet == 1


def test_resume_month_change_invalidates_profile_and_final_report(tmp_path):
    zones = _write_zones(
        tmp_path / "zones.csv",
        [{"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A"}],
    )
    parquet = _write_parquet(
        tmp_path / "jan_2024.parquet",
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE, tpep_pickup_datetime TIMESTAMP",
        [(100, 1, 15.0, "2024-01-12 08:30:00"), (100, 2, 25.0, "2024-01-13 09:45:00")],
    )
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"

    orchestrator = SquadOrchestrator(db_path=db_path, output_dir=output_dir, use_llm=False)
    first = orchestrator.run("2024-01", str(parquet), str(zones), run_id="month-switch")
    assert first["status"] == "ACCEPTED"
    assert first["metrics"]["out_of_month_rows"] == 0

    switched = orchestrator.run(
        "2025-01",
        str(parquet),
        str(zones),
        run_id="month-switch",
        resume=True,
    )
    assert switched["status"] == "REFUSED"
    assert "month_consistency" in switched["reason"]

    trace = json.loads((output_dir / "month-switch" / "trace.json").read_text(encoding="utf-8"))
    events = [entry["event"] for entry in trace]
    assert "MONTH_CHANGED_RECOMPUTED" in events
    assert "RESUMED_COMPLETED_RUN" not in events


@pytest.mark.parametrize(
    "blocked_sql",
    [
        "SELECT read_text('/etc/passwd') AS pickup_borough, pickup_zone, payment_type, SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count FROM reportable_trips GROUP BY 1, 2, 3",
        "SELECT read_blob('/etc/passwd') AS pickup_borough, pickup_zone, payment_type, SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count FROM reportable_trips GROUP BY 1, 2, 3",
        "SELECT * FROM parquet_scan('other.parquet') UNION ALL SELECT pickup_borough, pickup_zone, payment_type, SUM(total_amount), COUNT(*) FROM reportable_trips GROUP BY 1, 2, 3",
        "SELECT glob('*') AS pickup_borough, pickup_zone, payment_type, SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count FROM reportable_trips GROUP BY 1, 2, 3",
        "SELECT getenv('OPENAI_API_KEY') AS pickup_borough, pickup_zone, payment_type, SUM(total_amount) AS revenue_usd, COUNT(*) AS trip_count FROM reportable_trips GROUP BY 1, 2, 3",
    ],
)
def test_validate_safe_select_sql_rejects_duckdb_file_and_env_functions(blocked_sql):
    with pytest.raises(ValueError, match="Forbidden SQL keyword"):
        validate_safe_select_sql(blocked_sql)


def test_custom_payment_codes_honored_by_builder_and_verifier(tmp_path):
    contract = load_contract()
    custom_codes = dict(contract.get("payment_codes", {}))
    custom_codes[9] = "Corp Voucher"
    contract["payment_codes"] = custom_codes

    custom_contract_path = tmp_path / "custom_contract.yaml"
    custom_contract_path.write_text(yaml.safe_dump(contract), encoding="utf-8")

    zones = _write_zones(
        tmp_path / "zones.csv",
        [{"LocationID": 100, "Borough": "Manhattan", "Zone": "Zone A"}],
    )
    parquet = _write_parquet(
        tmp_path / "custom_pay.parquet",
        "PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE",
        [(100, 9, 42.0), (100, 1, 18.0)],
    )

    output_dir = tmp_path / "runs"
    orchestrator = SquadOrchestrator(
        contract_path=custom_contract_path,
        db_path=tmp_path / "state.sqlite",
        output_dir=output_dir,
        use_llm=False,
    )
    result = orchestrator.run("2024-01", str(parquet), str(zones), run_id="custom-pay")
    assert result["status"] == "ACCEPTED"
    assert result["metrics"]["revenue_usd"] == 60.0

    report = json.loads((output_dir / "custom-pay" / "report.json").read_text(encoding="utf-8"))
    by_payment = {row["payment_type"]: row for row in report["rows"]}
    assert "Corp Voucher" in by_payment
    assert by_payment["Corp Voucher"]["revenue_usd"] == 42.0
    assert by_payment["Corp Voucher"]["trip_count"] == 1


def test_gpt6_luna_default_model_and_pricing():
    assert BudgetConfig().model == "gpt-6-luna"

    in_tracker = BudgetTracker(model="gpt-6-luna", max_cost_usd=5.0)
    in_tracker.record_usage({"prompt_tokens": 1_000_000, "completion_tokens": 0})
    assert in_tracker.estimated_cost_usd == pytest.approx(0.10, abs=1e-8)

    out_tracker = BudgetTracker(model="gpt-6-luna", max_cost_usd=5.0)
    out_tracker.record_usage({"prompt_tokens": 0, "completion_tokens": 1_000_000})
    assert out_tracker.estimated_cost_usd == pytest.approx(0.50, abs=1e-8)

    combined = BudgetTracker(model="gpt-6-luna", max_cost_usd=5.0)
    combined.record_usage({"prompt_tokens": 500_000, "completion_tokens": 200_000})
    assert combined.estimated_cost_usd == pytest.approx(0.15, abs=1e-8)


def _seed_evidence_bundle(evidence_dir: Path, run_id: str) -> None:
    bundle_dir = evidence_dir / run_id
    bundle_dir.mkdir(parents=True, exist_ok=True)
    report = {
        "status": "ACCEPTED",
        "run_id": run_id,
        "month": "2024-01",
        "verification": {
            "status": "ACCEPTED",
            "checks": [],
            "metrics": {"revenue_usd": 100.0, "source_rows": 5},
        },
        "rows": [
            {
                "pickup_borough": "Manhattan",
                "pickup_zone": "Zone A",
                "payment_type": "Credit card",
                "revenue_usd": 100.0,
                "trip_count": 5,
            }
        ],
        "llm_usage": {
            "llm_calls": 1,
            "total_tokens": 200,
            "estimated_cost_usd": 0.0001,
            "steps_used": 4,
        },
    }
    trace = [
        {
            "stage": "PUBLISH",
            "event": "REPORT_ACCEPTED",
            "payload": {"revenue_usd": 100.0},
            "timestamp": "2024-01-15T12:00:00+00:00",
        }
    ]
    (bundle_dir / "report.json").write_text(json.dumps(report), encoding="utf-8")
    (bundle_dir / "trace.json").write_text(json.dumps(trace), encoding="utf-8")
    (bundle_dir / "revenue_by_zone_payment.csv").write_text(
        "pickup_borough,pickup_zone,payment_type,revenue_usd,trip_count\n"
        "Manhattan,Zone A,Credit card,100.0,5\n",
        encoding="utf-8",
    )


def test_dashboard_list_and_detail_for_running_completed_and_evidence(sample_files, tmp_path):
    parquet, zones = sample_files
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"
    evidence_dir = tmp_path / "evidence"

    orchestrator = SquadOrchestrator(db_path=db_path, output_dir=output_dir, use_llm=False)
    completed = orchestrator.run("2024-01", str(parquet), str(zones), run_id="completed-live")
    assert completed["status"] == "ACCEPTED"

    store = RunStore(db_path)
    try:
        store.ensure_run("running-live", "2024-01")
        store.save(
            "running-live",
            "profile",
            {
                "row_count": 42,
                "columns": [],
                "source_fingerprint": "fp-running",
                "source_path": str(parquet),
            },
        )
        store.set_stage("running-live", "PROFILED", source_fingerprint="fp-running")
        store.event("running-live", "STARTED", "RUN_STARTED", {"month": "2024-01"})
        store.event(
            "running-live",
            "PROFILE",
            "PROFILE_COMPLETED",
            {"rows": 42, "columns": 3},
        )
    finally:
        store.close()

    _seed_evidence_bundle(evidence_dir, "ev-sample")

    runs = list_all_runs(db_path=db_path, output_dir=output_dir, evidence_dir=evidence_dir)
    by_key = {(item["source"], item["id"]): item for item in runs}

    assert by_key[("live", "running-live")]["status"] == "RUNNING"
    assert by_key[("live", "running-live")]["current_stage"] == "PROFILED"
    assert by_key[("live", "running-live")]["source_rows"] == 42

    assert by_key[("live", "completed-live")]["status"] == "ACCEPTED"
    assert by_key[("live", "completed-live")]["revenue_usd"] == 60.0

    assert by_key[("evidence", "ev-sample")]["status"] == "ACCEPTED"
    assert by_key[("evidence", "ev-sample")]["revenue_usd"] == 100.0

    running_detail = get_run_detail(
        "running-live",
        source="live",
        db_path=db_path,
        output_dir=output_dir,
        evidence_dir=evidence_dir,
    )
    assert running_detail is not None
    assert running_detail["run"]["status"] == "RUNNING"
    assert running_detail["report"]["profile"]["row_count"] == 42
    assert len(running_detail["events"]) == 2

    completed_detail = get_run_detail(
        "completed-live",
        source="live",
        db_path=db_path,
        output_dir=output_dir,
        evidence_dir=evidence_dir,
    )
    assert completed_detail is not None
    assert completed_detail["run"]["status"] == "ACCEPTED"
    assert completed_detail["run"]["revenue_usd"] == 60.0
    assert len(completed_detail["rows"]) > 0

    evidence_detail = get_run_detail(
        "ev-sample",
        source="evidence",
        db_path=db_path,
        output_dir=output_dir,
        evidence_dir=evidence_dir,
    )
    assert evidence_detail is not None
    assert evidence_detail["run"]["source"] == "evidence"
    assert evidence_detail["run"]["revenue_usd"] == 100.0
    assert len(evidence_detail["trace"]) == 1


def test_dashboard_http_server_routes(sample_files, tmp_path):
    parquet, zones = sample_files
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"
    evidence_dir = tmp_path / "evidence"

    orchestrator = SquadOrchestrator(db_path=db_path, output_dir=output_dir, use_llm=False)
    res = orchestrator.run("2024-01", str(parquet), str(zones), run_id="http-run")
    assert res["status"] == "ACCEPTED"
    _seed_evidence_bundle(evidence_dir, "ev-http")

    handler = make_handler(db_path=db_path, output_dir=output_dir, evidence_dir=evidence_dir)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_address[1]}"

    try:
        with urllib.request.urlopen(f"{base_url}/", timeout=5) as resp:
            assert resp.status == 200
            assert "text/html" in resp.headers.get("Content-Type", "")
            html_body = resp.read().decode("utf-8")
            assert "<!DOCTYPE html>" in html_body
            assert "/walkthrough" in html_body

        with urllib.request.urlopen(f"{base_url}/walkthrough", timeout=5) as resp:
            assert resp.status == 200
            assert "text/html" in resp.headers.get("Content-Type", "")
            walkthrough_body = resp.read().decode("utf-8")
            assert "<!DOCTYPE html>" in walkthrough_body
            assert "Code Walkthrough" in walkthrough_body
            assert "IndependentVerifierAgent" in walkthrough_body

        with urllib.request.urlopen(f"{base_url}/api/health", timeout=5) as resp:
            assert resp.status == 200
            assert json.loads(resp.read().decode("utf-8")) == {"status": "ok"}

        with urllib.request.urlopen(f"{base_url}/api/runs", timeout=5) as resp:
            assert resp.status == 200
            runs_payload = json.loads(resp.read().decode("utf-8"))
            run_ids = {item["id"] for item in runs_payload}
            assert {"http-run", "ev-http"}.issubset(run_ids)

        with urllib.request.urlopen(f"{base_url}/api/run?id=http-run&source=live", timeout=5) as resp:
            assert resp.status == 200
            detail = json.loads(resp.read().decode("utf-8"))
            assert detail["run"]["id"] == "http-run"
            assert detail["report"]["status"] == "ACCEPTED"

        with urllib.request.urlopen(f"{base_url}/api/run?id=ev-http&source=evidence", timeout=5) as resp:
            assert resp.status == 200
            ev_detail = json.loads(resp.read().decode("utf-8"))
            assert ev_detail["run"]["source"] == "evidence"

        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(f"{base_url}/api/run?id=unknown-run-id&source=auto", timeout=5)
        assert exc_info.value.code == 404
        error_payload = json.loads(exc_info.value.read().decode("utf-8"))
        assert "error" in error_payload
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_dashboard_trigger_and_download_endpoints(tmp_path):
    db_path = tmp_path / "state.sqlite"
    output_dir = tmp_path / "runs"
    evidence_dir = tmp_path / "evidence"
    _seed_evidence_bundle(evidence_dir, "ev-dl")

    handler = make_handler(db_path=db_path, output_dir=output_dir, evidence_dir=evidence_dir)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_address[1]}"

    try:
        bad_req = urllib.request.Request(
            f"{base_url}/api/trigger",
            data=json.dumps({"scenario": "../etc/passwd"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as bad_exc:
            urllib.request.urlopen(bad_req, timeout=5)
        assert bad_exc.value.code == 400
        assert "Unsupported scenario" in json.loads(bad_exc.value.read().decode("utf-8"))["error"]

        good_req = urllib.request.Request(
            f"{base_url}/api/trigger",
            data=json.dumps({"scenario": "demo-refusal", "use_llm": False}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(good_req, timeout=5) as resp:
            assert resp.status == 202
            triggered = json.loads(resp.read().decode("utf-8"))
            run_id = triggered["run_id"]
            assert triggered["source"] == "live"

        detail = None
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            detail = get_run_detail(
                run_id,
                source="live",
                db_path=db_path,
                output_dir=output_dir,
                evidence_dir=evidence_dir,
            )
            if detail and detail["run"]["status"] != "RUNNING":
                break
            time.sleep(0.05)

        assert detail is not None
        assert detail["run"]["status"] == "REFUSED"

        with urllib.request.urlopen(
            f"{base_url}/api/download?id=ev-dl&source=evidence&type=csv", timeout=5
        ) as resp:
            assert resp.status == 200
            assert 'filename="ev-dl_revenue_by_zone_payment.csv"' in resp.headers.get(
                "Content-Disposition", ""
            )
            csv_text = resp.read().decode("utf-8")
            assert "pickup_borough,pickup_zone,payment_type,revenue_usd,trip_count" in csv_text

        with urllib.request.urlopen(
            f"{base_url}/api/download?id=ev-dl&source=evidence&type=report", timeout=5
        ) as resp:
            assert resp.status == 200
            assert 'filename="ev-dl_report.json"' in resp.headers.get("Content-Disposition", "")
            assert json.loads(resp.read().decode("utf-8"))["status"] == "ACCEPTED"

        with urllib.request.urlopen(
            f"{base_url}/api/download?id=ev-dl&source=evidence&type=trace", timeout=5
        ) as resp:
            assert resp.status == 200
            assert 'filename="ev-dl_trace.json"' in resp.headers.get("Content-Disposition", "")
            trace_payload = json.loads(resp.read().decode("utf-8"))
            assert trace_payload[0]["event"] == "REPORT_ACCEPTED"

        with pytest.raises(urllib.error.HTTPError) as missing_exc:
            urllib.request.urlopen(
                f"{base_url}/api/download?id=unknown-id&source=evidence&type=report", timeout=5
            )
        assert missing_exc.value.code == 404
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)




