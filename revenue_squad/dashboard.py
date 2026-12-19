from __future__ import annotations

import csv
import io
import json
import os
import sqlite3
import threading
import urllib.parse
import uuid
import webbrowser
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import duckdb

from .orchestrator import SquadOrchestrator
from .persistence import RunStore


def _load_dotenv(path: str | Path = ".env") -> None:
    env_path = Path(path)
    if not env_path.is_file():
        return
    try:
        lines = env_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if key:
            os.environ.setdefault(key, val)


def _connect_readonly(db_path: Path) -> sqlite3.Connection | None:
    """Open a read-only SQLite connection compatible with WAL mode."""
    if not db_path.is_file():
        return None
    resolved = db_path.resolve()
    uri = f"file:{urllib.parse.quote(str(resolved))}?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        return conn
    except sqlite3.Error:
        return None


def _safe_json_loads(raw: Any, default: Any = None) -> Any:
    if not isinstance(raw, str):
        return default
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return default


def _read_json_file(path: Path) -> Any:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _read_csv_rows(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    rows: list[dict[str, Any]] = []
    try:
        with path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                parsed: dict[str, Any] = dict(row)
                if "revenue_usd" in parsed and parsed["revenue_usd"] not in (None, ""):
                    try:
                        parsed["revenue_usd"] = float(parsed["revenue_usd"])
                    except ValueError:
                        pass
                if "trip_count" in parsed and parsed["trip_count"] not in (None, ""):
                    try:
                        parsed["trip_count"] = int(parsed["trip_count"])
                    except ValueError:
                        pass
                rows.append(parsed)
    except OSError:
        return []
    return rows


def _parse_iso_timestamp(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.timestamp()
    except ValueError:
        return None


def _is_safe_run_id(run_id: str) -> bool:
    if not run_id or run_id in {".", ".."} or run_id.startswith("_"):
        return False
    return "/" not in run_id and "\\" not in run_id and ".." not in Path(run_id).parts


def _resolve_bundle_dir(base_dir: Path, run_id: str) -> Path | None:
    if not _is_safe_run_id(run_id) or not base_dir.is_dir():
        return None
    candidate = (base_dir / run_id).resolve()
    try:
        candidate.relative_to(base_dir.resolve())
    except ValueError:
        return None
    return candidate if candidate.is_dir() else None


def _extract_month(report: dict[str, Any] | None, trace: list[dict[str, Any]] | None) -> str | None:
    if isinstance(report, dict) and report.get("month"):
        return str(report["month"])
    for item in trace or []:
        if item.get("event") == "RUN_STARTED" and isinstance(item.get("payload"), dict):
            month = item["payload"].get("month")
            if month:
                return str(month)
    return None


def _extract_revenue_and_rows(
    report: dict[str, Any] | None,
    artifacts: dict[str, Any] | None = None,
) -> tuple[float | None, int | None]:
    revenue_usd: float | None = None
    source_rows: int | None = None

    sources: list[dict[str, Any]] = []
    if isinstance(report, dict):
        sources.append(report)
    if isinstance(artifacts, dict):
        for key in ("final_report", "refusal"):
            if isinstance(artifacts.get(key), dict):
                sources.append(artifacts[key])

    for src in sources:
        verification = src.get("verification")
        if isinstance(verification, dict):
            metrics = verification.get("metrics")
            if isinstance(metrics, dict):
                if revenue_usd is None and metrics.get("revenue_usd") is not None:
                    revenue_usd = float(metrics["revenue_usd"])
                if source_rows is None and metrics.get("source_rows") is not None:
                    source_rows = int(metrics["source_rows"])
        profile = src.get("profile")
        if isinstance(profile, dict) and source_rows is None and profile.get("row_count") is not None:
            source_rows = int(profile["row_count"])

    if isinstance(artifacts, dict):
        if revenue_usd is None or source_rows is None:
            attempt_keys = sorted(
                (k for k in artifacts if k.startswith("verification_attempt_")),
                key=lambda k: int(k.rsplit("_", 1)[-1]) if k.rsplit("_", 1)[-1].isdigit() else -1,
                reverse=True,
            )
            for key in attempt_keys:
                attempt = artifacts.get(key)
                if isinstance(attempt, dict) and isinstance(attempt.get("metrics"), dict):
                    metrics = attempt["metrics"]
                    if revenue_usd is None and metrics.get("revenue_usd") is not None:
                        revenue_usd = float(metrics["revenue_usd"])
                    if source_rows is None and metrics.get("source_rows") is not None:
                        source_rows = int(metrics["source_rows"])
                    break
        profile_art = artifacts.get("profile")
        if isinstance(profile_art, dict) and source_rows is None and profile_art.get("row_count") is not None:
            source_rows = int(profile_art["row_count"])

    return revenue_usd, source_rows


def _build_bundle_summary(bundle_dir: Path, source: str) -> dict[str, Any] | None:
    report = _read_json_file(bundle_dir / "report.json")
    if not isinstance(report, dict):
        return None
    trace = _read_json_file(bundle_dir / "trace.json")
    trace_list = trace if isinstance(trace, list) else []

    status = str(report.get("status") or "UNKNOWN")
    if status == "ACCEPTED":
        current_stage = "COMPLETED"
    elif status == "REFUSED":
        current_stage = "REFUSED"
    elif trace_list:
        current_stage = str(trace_list[-1].get("stage") or "UNKNOWN")
    else:
        current_stage = "UNKNOWN"

    usage = report.get("llm_usage") if isinstance(report.get("llm_usage"), dict) else {}
    revenue_usd, source_rows = _extract_revenue_and_rows(report)

    updated_at = _parse_iso_timestamp(report.get("generated_at"))
    if updated_at is None and trace_list:
        updated_at = _parse_iso_timestamp(trace_list[-1].get("timestamp"))
    if updated_at is None:
        try:
            updated_at = (bundle_dir / "report.json").stat().st_mtime
        except OSError:
            updated_at = None

    return {
        "id": str(report.get("run_id") or bundle_dir.name),
        "bundle_dir": bundle_dir.name,
        "source": source,
        "month": _extract_month(report, trace_list),
        "status": status,
        "current_stage": current_stage,
        "repair_attempts": int(report.get("repair_attempts") or 0),
        "step_count": int(usage.get("steps_used") or len(trace_list)),
        "total_tokens": int(usage.get("total_tokens") or 0),
        "total_cost_usd": float(usage.get("estimated_cost_usd") or 0.0),
        "llm_calls": int(usage.get("llm_calls") or 0),
        "updated_at": updated_at,
        "revenue_usd": revenue_usd,
        "source_rows": source_rows,
        "refusal_reason": report.get("refusal_reason"),
    }


def _load_sqlite_artifacts(conn: sqlite3.Connection, run_id: str) -> dict[str, Any]:
    artifacts: dict[str, Any] = {}
    try:
        rows = conn.execute(
            "SELECT name, payload FROM artifacts WHERE run_id = ?",
            (run_id,),
        ).fetchall()
    except sqlite3.Error:
        return artifacts
    for row in rows:
        artifacts[str(row["name"])] = _safe_json_loads(row["payload"], row["payload"])
    return artifacts


def _load_sqlite_events(conn: sqlite3.Connection, run_id: str) -> list[dict[str, Any]]:
    try:
        rows = conn.execute(
            "SELECT stage, event, payload, created_at FROM events WHERE run_id = ? ORDER BY id",
            (run_id,),
        ).fetchall()
    except sqlite3.Error:
        return []
    return [
        {
            "stage": str(row["stage"]),
            "event": str(row["event"]),
            "payload": _safe_json_loads(row["payload"], {}),
            "timestamp": row["created_at"],
        }
        for row in rows
    ]


def list_all_runs(
    db_path: str | Path = "runs/state.sqlite",
    output_dir: str | Path = "runs",
    evidence_dir: str | Path = "evidence",
) -> list[dict[str, Any]]:
    """Return unified run summaries from SQLite state, local output bundles, and evidence bundles."""
    db_file = Path(db_path)
    out_path = Path(output_dir)
    ev_path = Path(evidence_dir)

    runs: list[dict[str, Any]] = []
    live_ids: set[str] = set()

    conn = _connect_readonly(db_file)
    if conn is not None:
        try:
            db_rows = conn.execute("SELECT * FROM runs ORDER BY updated_at DESC").fetchall()
            for row in db_rows:
                row_dict = dict(row)
                run_id = str(row_dict["run_id"])
                live_ids.add(run_id)
                artifacts = _load_sqlite_artifacts(conn, run_id)
                fallback_report = None
                bundle_dir = _resolve_bundle_dir(out_path, run_id)
                if bundle_dir is not None:
                    fallback_report = _read_json_file(bundle_dir / "report.json")
                revenue_usd, source_rows = _extract_revenue_and_rows(fallback_report, artifacts)

                usage = {}
                for report_key in ("final_report", "refusal"):
                    art = artifacts.get(report_key)
                    if isinstance(art, dict) and isinstance(art.get("llm_usage"), dict):
                        usage = art["llm_usage"]
                        break
                if not usage and isinstance(fallback_report, dict) and isinstance(
                    fallback_report.get("llm_usage"), dict
                ):
                    usage = fallback_report["llm_usage"]

                runs.append(
                    {
                        "id": run_id,
                        "source": "live",
                        "month": row_dict.get("month"),
                        "status": str(row_dict.get("status") or "RUNNING"),
                        "current_stage": str(row_dict.get("current_stage") or "STARTED"),
                        "repair_attempts": int(row_dict.get("repair_attempts") or 0),
                        "step_count": int(row_dict.get("step_count") or usage.get("steps_used") or 0),
                        "total_tokens": int(row_dict.get("total_tokens") or usage.get("total_tokens") or 0),
                        "total_cost_usd": float(
                            row_dict.get("total_cost_usd") or usage.get("estimated_cost_usd") or 0.0
                        ),
                        "llm_calls": int(usage.get("llm_calls") or 0),
                        "updated_at": row_dict.get("updated_at"),
                        "revenue_usd": revenue_usd,
                        "source_rows": source_rows,
                        "refusal_reason": row_dict.get("refusal_reason"),
                    }
                )
        except sqlite3.Error:
            pass
        finally:
            conn.close()

    if out_path.is_dir():
        for child in sorted(out_path.iterdir()):
            if not child.is_dir() or child.name.startswith("_") or child.name in live_ids:
                continue
            summary = _build_bundle_summary(child, source="runs")
            if summary is not None and summary["id"] not in live_ids:
                runs.append(summary)

    if ev_path.is_dir():
        for child in sorted(ev_path.iterdir()):
            if not child.is_dir() or child.name.startswith("_"):
                continue
            summary = _build_bundle_summary(child, source="evidence")
            if summary is not None:
                summary["id"] = child.name
                runs.append(summary)

    def _sort_key(item: dict[str, Any]) -> tuple[int, int, float]:
        source_rank = 0 if item["source"] in ("live", "runs") else 1
        running_rank = 0 if item["status"] == "RUNNING" else 1
        updated = float(item["updated_at"]) if isinstance(item.get("updated_at"), (int, float)) else 0.0
        return (source_rank, running_rank, -updated)

    runs.sort(key=_sort_key)
    return runs


def _synthesize_live_report(
    row_dict: dict[str, Any],
    artifacts: dict[str, Any],
    events: list[dict[str, Any]],
    fallback_report: dict[str, Any] | None,
) -> dict[str, Any]:
    """Assemble full or partial report state for a live SQLite run, even while RUNNING."""
    if isinstance(artifacts.get("final_report"), dict):
        report = dict(artifacts["final_report"])
    elif isinstance(artifacts.get("refusal"), dict):
        report = dict(artifacts["refusal"])
    elif isinstance(fallback_report, dict):
        report = dict(fallback_report)
    else:
        report = {}

    report.setdefault("run_id", row_dict["run_id"])
    report.setdefault("month", row_dict.get("month"))
    report.setdefault("status", row_dict.get("status", "RUNNING"))
    report["current_stage"] = row_dict.get("current_stage", "STARTED")
    report.setdefault("repair_attempts", int(row_dict.get("repair_attempts") or 0))
    if row_dict.get("refusal_reason") and not report.get("refusal_reason"):
        report["refusal_reason"] = row_dict["refusal_reason"]

    if "profile" not in report and isinstance(artifacts.get("profile"), dict):
        report["profile"] = artifacts["profile"]

    drift_art = artifacts.get("drift")
    drift_decision = None
    if isinstance(report.get("drift_decision"), dict):
        drift_decision = report["drift_decision"]
    elif isinstance(report.get("drift"), dict):
        drift_decision = report["drift"]
    elif isinstance(drift_art, dict) and isinstance(drift_art.get("decision"), dict):
        drift_decision = drift_art["decision"]
    elif isinstance(drift_art, dict) and "status" in drift_art:
        drift_decision = drift_art

    if drift_decision is not None:
        report["drift_decision"] = drift_decision
        report.setdefault("schema_mapping", drift_decision.get("mapping", {}))

    query_out = artifacts.get("query_output")
    if isinstance(query_out, dict):
        if "generated_sql" not in report and query_out.get("sql"):
            report["generated_sql"] = query_out["sql"]
        if "rows" not in report and isinstance(query_out.get("rows"), list):
            report["rows"] = query_out["rows"]

    if "generated_sql" not in report:
        for ev in reversed(events):
            payload = ev.get("payload")
            if isinstance(payload, dict) and payload.get("sql"):
                report["generated_sql"] = payload["sql"]
                break

    if "verification" not in report:
        attempt_keys = sorted(
            (k for k in artifacts if k.startswith("verification_attempt_")),
            key=lambda k: int(k.rsplit("_", 1)[-1]) if k.rsplit("_", 1)[-1].isdigit() else -1,
            reverse=True,
        )
        for key in attempt_keys:
            if isinstance(artifacts.get(key), dict):
                report["verification"] = artifacts[key]
                break

    if "llm_usage" not in report:
        report["llm_usage"] = {
            "llm_calls": 0,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": int(row_dict.get("total_tokens") or 0),
            "estimated_cost_usd": float(row_dict.get("total_cost_usd") or 0.0),
            "steps_used": int(row_dict.get("step_count") or 0),
        }

    return report


def _normalize_bundle_detail(
    bundle_dir: Path,
    run_id: str,
    source: str,
) -> dict[str, Any] | None:
    report = _read_json_file(bundle_dir / "report.json")
    if not isinstance(report, dict):
        return None
    trace = _read_json_file(bundle_dir / "trace.json")
    trace_list = trace if isinstance(trace, list) else []

    normalized_report = dict(report)
    if "drift_decision" not in normalized_report and isinstance(normalized_report.get("drift"), dict):
        normalized_report["drift_decision"] = normalized_report["drift"]
        normalized_report.setdefault("schema_mapping", normalized_report["drift"].get("mapping", {}))

    rows = normalized_report.get("rows")
    if not isinstance(rows, list):
        rows = _read_csv_rows(bundle_dir / "revenue_by_zone_payment.csv")

    summary = _build_bundle_summary(bundle_dir, source=source)
    if summary is not None and source == "evidence":
        summary["id"] = run_id

    return {
        "run": summary,
        "report": normalized_report,
        "trace": trace_list,
        "events": trace_list,
        "rows": rows,
        "artifacts": {},
    }


def get_run_detail(
    run_id: str,
    source: str = "live",
    db_path: str | Path = "runs/state.sqlite",
    output_dir: str | Path = "runs",
    evidence_dir: str | Path = "evidence",
) -> dict[str, Any] | None:
    """Return full or live-partial run detail (metadata, report/artifacts, trace events, grouped rows)."""
    if not _is_safe_run_id(run_id):
        return None

    db_file = Path(db_path)
    out_path = Path(output_dir)
    ev_path = Path(evidence_dir)

    if source in ("", "auto", "live"):
        conn = _connect_readonly(db_file)
        if conn is not None:
            try:
                row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
                if row is not None:
                    row_dict = dict(row)
                    artifacts = _load_sqlite_artifacts(conn, run_id)
                    events = _load_sqlite_events(conn, run_id)
                    bundle_dir = _resolve_bundle_dir(out_path, run_id)
                    fallback_report = (
                        _read_json_file(bundle_dir / "report.json") if bundle_dir is not None else None
                    )
                    report = _synthesize_live_report(row_dict, artifacts, events, fallback_report)
                    rows = report.get("rows") if isinstance(report.get("rows"), list) else []
                    if not rows and bundle_dir is not None:
                        rows = _read_csv_rows(bundle_dir / "revenue_by_zone_payment.csv")
                    revenue_usd, source_rows = _extract_revenue_and_rows(report, artifacts)
                    usage = report.get("llm_usage") if isinstance(report.get("llm_usage"), dict) else {}

                    run_meta = {
                        "id": run_id,
                        "source": "live",
                        "month": row_dict.get("month") or report.get("month"),
                        "status": str(row_dict.get("status") or report.get("status") or "RUNNING"),
                        "current_stage": str(row_dict.get("current_stage") or "STARTED"),
                        "repair_attempts": int(row_dict.get("repair_attempts") or 0),
                        "step_count": int(row_dict.get("step_count") or usage.get("steps_used") or 0),
                        "total_tokens": int(row_dict.get("total_tokens") or usage.get("total_tokens") or 0),
                        "total_cost_usd": float(
                            row_dict.get("total_cost_usd") or usage.get("estimated_cost_usd") or 0.0
                        ),
                        "llm_calls": int(usage.get("llm_calls") or 0),
                        "updated_at": row_dict.get("updated_at"),
                        "revenue_usd": revenue_usd,
                        "source_rows": source_rows,
                        "refusal_reason": row_dict.get("refusal_reason") or report.get("refusal_reason"),
                    }
                    return {
                        "run": run_meta,
                        "report": report,
                        "trace": events,
                        "events": events,
                        "rows": rows,
                        "artifacts": artifacts,
                    }
            except sqlite3.Error:
                pass
            finally:
                conn.close()
        if source == "live":
            return None

    if source in ("", "auto", "runs"):
        bundle_dir = _resolve_bundle_dir(out_path, run_id)
        if bundle_dir is not None:
            detail = _normalize_bundle_detail(bundle_dir, run_id=run_id, source="runs")
            if detail is not None:
                return detail
        if source == "runs":
            return None

    if source in ("", "auto", "evidence"):
        bundle_dir = _resolve_bundle_dir(ev_path, run_id)
        if bundle_dir is not None:
            detail = _normalize_bundle_detail(bundle_dir, run_id=run_id, source="evidence")
            if detail is not None:
                return detail

    return None


def _find_data_dir(out_path: Path, ev_path: Path) -> Path:
    candidates = [
        Path("data"),
        out_path.parent / "data",
        ev_path.parent / "data",
    ]
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    return Path("data")


def _ensure_demo_zone_lookup(demo_dir: Path, data_dir: Path) -> Path:
    real_zones = data_dir / "taxi_zone_lookup.csv"
    if real_zones.is_file():
        return real_zones
    fallback = demo_dir / "taxi_zone_lookup.csv"
    if not fallback.is_file():
        fallback.write_text(
            "LocationID,Borough,Zone,service_zone\n"
            "132,Queens,JFK Airport,Airports\n"
            "161,Manhattan,Midtown Center,Yellow Zone\n"
            "236,Manhattan,Upper East Side North,Yellow Zone\n",
            encoding="utf-8",
        )
    return fallback


def _create_demo_drift_parquet(demo_dir: Path) -> Path:
    demo_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = demo_dir / "demo_drift.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE tmp_drift AS
            SELECT * FROM (
                VALUES
                    (TIMESTAMP '2025-02-05 09:15:00', 161, 1, CAST(28.00 AS DECIMAL(4,2)), 'note_a'),
                    (TIMESTAMP '2025-02-05 10:20:00', 132, 2, CAST(42.50 AS DECIMAL(4,2)), 'note_b'),
                    (TIMESTAMP '2025-02-06 11:05:00', 236, 1, CAST(15.75 AS DECIMAL(4,2)), 'note_c'),
                    (TIMESTAMP '2025-02-07 14:30:00', 161, 3, CAST(19.25 AS DECIMAL(4,2)), 'note_d'),
                    (TIMESTAMP '2025-02-08 16:45:00', 132, 4, CAST(-5.00 AS DECIMAL(4,2)), 'refund'),
                    (TIMESTAMP '2025-02-09 18:00:00', 236, 0, CAST(0.00 AS DECIMAL(4,2)), 'zero_fare')
            ) AS t(tpep_pickup_datetime, pu_zone_id, pay_method, trip_total_usd, unexpected_note)
            """
        )
        escaped = str(parquet_path).replace("'", "''")
        con.execute(f"COPY tmp_drift TO '{escaped}' (FORMAT PARQUET)")
    finally:
        con.close()
    return parquet_path


def _create_demo_refusal_parquet(demo_dir: Path) -> Path:
    demo_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = demo_dir / "demo_refusal.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE tmp_refusal AS
            SELECT * FROM (
                VALUES
                    (TIMESTAMP '2025-03-05 10:00:00', 132, 1, CAST(4.2 AS DECIMAL(2,1))),
                    (TIMESTAMP '2025-03-05 11:00:00', 161, 2, CAST(1.8 AS DECIMAL(2,1)))
            ) AS t(tpep_pickup_datetime, pu_zone_id, pay_method, trip_distance)
            """
        )
        escaped = str(parquet_path).replace("'", "''")
        con.execute(f"COPY tmp_refusal TO '{escaped}' (FORMAT PARQUET)")
    finally:
        con.close()
    return parquet_path


def _trigger_scenario_run(
    scenario: str,
    use_llm: bool,
    db_path: Path,
    output_dir: Path,
    evidence_dir: Path,
) -> tuple[int, dict[str, Any]]:
    """Validate an allow-listed scenario and launch SquadOrchestrator asynchronously."""
    allowed = {"2024-01", "2025-01", "demo-drift", "demo-refusal"}
    if scenario not in allowed:
        return HTTPStatus.BAD_REQUEST, {
            "error": f"Unsupported scenario '{scenario}'. Allowed: {', '.join(sorted(allowed))}"
        }

    _load_dotenv()
    data_dir = _find_data_dir(output_dir, evidence_dir)
    demo_dir = output_dir / "_demo_inputs"

    if scenario in ("2024-01", "2025-01"):
        month = scenario
        parquet_path = data_dir / f"yellow_tripdata_{month}.parquet"
        if not parquet_path.is_file():
            return HTTPStatus.BAD_REQUEST, {
                "error": f"Missing local dataset: {parquet_path}. Run `revenue-squad run --month {month}` first to cache it."
            }
        zone_candidate = data_dir / "taxi_zone_lookup.csv"
        zone_path: Path | None = zone_candidate if zone_candidate.is_file() else None
    elif scenario == "demo-drift":
        month = "2025-02"
        parquet_path = _create_demo_drift_parquet(demo_dir)
        zone_path = _ensure_demo_zone_lookup(demo_dir, data_dir)
    else:
        month = "2025-03"
        parquet_path = _create_demo_refusal_parquet(demo_dir)
        zone_path = _ensure_demo_zone_lookup(demo_dir, data_dir)

    run_id = f"live-{scenario}-{uuid.uuid4().hex[:6]}"
    store = RunStore(db_path)
    try:
        store.ensure_run(run_id, month)
    finally:
        store.close()

    def _worker() -> None:
        try:
            orchestrator = SquadOrchestrator(
                db_path=db_path,
                output_dir=output_dir,
                use_llm=use_llm,
            )
            orchestrator.run(
                month=month,
                parquet_path=str(parquet_path),
                zone_lookup_path=str(zone_path) if zone_path else None,
                run_id=run_id,
            )
        except Exception as exc:  # noqa: BLE001
            err_store = RunStore(db_path)
            try:
                err_store.ensure_run(run_id, month)
                err_store.set_stage(run_id, "REFUSED", status="REFUSED", refusal_reason=str(exc))
                err_store.event(run_id, "REFUSAL", "REPORT_REFUSED", {"reason": str(exc)})
            finally:
                err_store.close()

    thread = threading.Thread(target=_worker, name=f"squad-{run_id}", daemon=True)
    thread.start()
    return HTTPStatus.ACCEPTED, {"run_id": run_id, "source": "live", "month": month}


def _build_download_payload(
    run_id: str,
    source: str,
    kind: str,
    db_path: Path,
    output_dir: Path,
    evidence_dir: Path,
) -> tuple[bytes, str, str] | None:
    """Return (bytes, content_type, filename) for csv|report|trace downloads."""
    if not _is_safe_run_id(run_id) or kind not in {"csv", "report", "trace"}:
        return None

    base_dir = evidence_dir if source == "evidence" else output_dir
    bundle_dir = _resolve_bundle_dir(base_dir, run_id)

    if bundle_dir is not None:
        if kind == "csv":
            csv_file = bundle_dir / "revenue_by_zone_payment.csv"
            if csv_file.is_file():
                return (
                    csv_file.read_bytes(),
                    "text/csv; charset=utf-8",
                    f"{run_id}_revenue_by_zone_payment.csv",
                )
        elif kind == "report":
            rep_file = bundle_dir / "report.json"
            if rep_file.is_file():
                return (
                    rep_file.read_bytes(),
                    "application/json; charset=utf-8",
                    f"{run_id}_report.json",
                )
        elif kind == "trace":
            tr_file = bundle_dir / "trace.json"
            if tr_file.is_file():
                return (
                    tr_file.read_bytes(),
                    "application/json; charset=utf-8",
                    f"{run_id}_trace.json",
                )

    detail = get_run_detail(
        run_id=run_id,
        source=source or "auto",
        db_path=db_path,
        output_dir=output_dir,
        evidence_dir=evidence_dir,
    )
    if detail is None:
        return None

    if kind == "report":
        body = json.dumps(detail.get("report") or {}, indent=2, default=str).encode("utf-8")
        return body, "application/json; charset=utf-8", f"{run_id}_report.json"
    if kind == "trace":
        body = json.dumps(detail.get("trace") or [], indent=2, default=str).encode("utf-8")
        return body, "application/json; charset=utf-8", f"{run_id}_trace.json"

    rows = detail.get("rows") or []
    buf = io.StringIO()
    if rows:
        writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    else:
        buf.write("pickup_borough,pickup_zone,payment_type,revenue_usd,trip_count\n")
    return buf.getvalue().encode("utf-8"), "text/csv; charset=utf-8", f"{run_id}_revenue_by_zone_payment.csv"


def make_handler(
    db_path: str | Path = "runs/state.sqlite",
    output_dir: str | Path = "runs",
    evidence_dir: str | Path = "evidence",
) -> type[BaseHTTPRequestHandler]:
    """Create a request handler bound to the configured run stores."""
    db_p = Path(db_path)
    out_p = Path(output_dir)
    ev_p = Path(evidence_dir)

    class DashboardHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_html(self, html: str) -> None:
            body = html.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            route = parsed.path

            if route in ("/", "/index.html"):
                self._send_html(DASHBOARD_HTML)
                return

            if route == "/walkthrough":
                self._send_html(WALKTHROUGH_HTML)
                return

            if route == "/api/health":
                self._send_json(HTTPStatus.OK, {"status": "ok"})
                return

            if route == "/api/runs":
                runs = list_all_runs(db_path=db_p, output_dir=out_p, evidence_dir=ev_p)
                self._send_json(HTTPStatus.OK, runs)
                return

            if route == "/api/run":
                params = urllib.parse.parse_qs(parsed.query)
                run_id = (params.get("id") or [""])[0].strip()
                source = (params.get("source") or ["auto"])[0].strip()
                if not run_id:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Missing run id"})
                    return
                detail = get_run_detail(
                    run_id=run_id,
                    source=source,
                    db_path=db_p,
                    output_dir=out_p,
                    evidence_dir=ev_p,
                )
                if detail is None:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"error": f"Run not found: {run_id} ({source})"},
                    )
                    return
                self._send_json(HTTPStatus.OK, detail)
                return

            if route == "/api/download":
                params = urllib.parse.parse_qs(parsed.query)
                run_id = (params.get("id") or [""])[0].strip()
                source = (params.get("source") or ["auto"])[0].strip()
                kind = (params.get("file") or params.get("type") or ["report"])[0].strip().lower()
                downloaded = _build_download_payload(
                    run_id=run_id,
                    source=source,
                    kind=kind,
                    db_path=db_p,
                    output_dir=out_p,
                    evidence_dir=ev_p,
                )
                if downloaded is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Artifact not found"})
                    return
                body, content_type, filename = downloaded
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            if parsed.path != "/api/trigger":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
                return

            try:
                content_length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid Content-Length"})
                return
            if content_length <= 0 or content_length > 65536:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid request body size"})
                return

            raw_body = self.rfile.read(content_length).decode("utf-8", errors="replace")
            payload = _safe_json_loads(raw_body)
            if not isinstance(payload, dict):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Body must be JSON object"})
                return

            scenario = str(payload.get("scenario") or "").strip()
            use_llm = bool(payload.get("use_llm", True))
            status, body = _trigger_scenario_run(
                scenario=scenario,
                use_llm=use_llm,
                db_path=db_p,
                output_dir=out_p,
                evidence_dir=ev_p,
            )
            self._send_json(status, body)

    return DashboardHandler


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def serve_dashboard(
    host: str = "127.0.0.1",
    port: int = 8501,
    db_path: str | Path = "runs/state.sqlite",
    output_dir: str | Path = "runs",
    evidence_dir: str | Path = "evidence",
    open_browser: bool = False,
) -> None:
    """Serve the live revenue squad observability dashboard over HTTP."""
    _load_dotenv()
    handler_cls = make_handler(db_path=db_path, output_dir=output_dir, evidence_dir=evidence_dir)
    server = _ReusableThreadingHTTPServer((host, port), handler_cls)
    actual_port = server.server_address[1]
    url = f"http://{host}:{actual_port}"
    print(f"Verifiable Revenue Squad Dashboard running at {url}")
    print(f"Watching SQLite DB: {db_path} | Output dir: {output_dir} | Evidence dir: {evidence_dir}")
    if open_browser:
        threading.Timer(0.4, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down dashboard server.")
    finally:
        server.server_close()


DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Verifiable Revenue Squad — Pipeline &amp; Audit Workbench</title>
  <style>
    :root {
      --bg: #f8fafc;
      --surface: #ffffff;
      --surface-muted: #f1f5f9;
      --border: #e2e8f0;
      --border-strong: #cbd5e1;
      --text: #0f172a;
      --text-secondary: #334155;
      --text-muted: #475569;
      --text-dim: #64748b;
      --emerald: #059669;
      --emerald-bg: #ecfdf5;
      --emerald-border: #a7f3d0;
      --amber: #d97706;
      --amber-bg: #fffbeb;
      --amber-border: #fde68a;
      --rose: #dc2626;
      --rose-bg: #fef2f2;
      --rose-border: #fecaca;
      --cobalt: #2563eb;
      --cobalt-bg: #eff6ff;
      --cobalt-border: #bfdbfe;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      --sans: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      --radius: 10px;
      --shadow-sm: 0 1px 2px rgba(15, 23, 42, 0.04);
    }

    * { box-sizing: border-box; }
    html, body {
      margin: 0;
      padding: 0;
      background: var(--bg);
      color: var(--text);
      font-family: var(--sans);
      font-size: 13.5px;
      line-height: 1.5;
      -webkit-font-smoothing: antialiased;
    }

    .app {
      display: grid;
      grid-template-columns: 300px 1fr;
      grid-template-rows: auto 1fr;
      min-height: 100vh;
    }

    .topbar {
      grid-column: 1 / -1;
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      padding: 10px 20px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 14px;
      flex-wrap: wrap;
      position: sticky;
      top: 0;
      z-index: 30;
    }

    .brand {
      display: flex;
      align-items: center;
      gap: 10px;
    }

    .brand-mark {
      width: 28px;
      height: 28px;
      border-radius: 7px;
      background: var(--text);
      color: #ffffff;
      display: grid;
      place-items: center;
      flex-shrink: 0;
    }

    .brand-title {
      font-size: 14.5px;
      font-weight: 700;
      letter-spacing: -0.015em;
      color: var(--text);
    }

    .brand-sub {
      font-size: 12px;
      color: var(--text-dim);
      margin-left: 4px;
    }

    .launcher {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
      background: var(--bg);
      border: 1px solid var(--border);
      padding: 5px 8px;
      border-radius: 9px;
    }

    .launcher-label {
      font-size: 11.5px;
      font-weight: 600;
      color: var(--text-muted);
      padding-left: 4px;
    }

    .ctrl-select, .ctrl-input {
      background: var(--surface);
      border: 1px solid var(--border-strong);
      border-radius: 7px;
      padding: 5px 9px;
      font-size: 12.5px;
      color: var(--text);
      font-family: var(--sans);
      outline: none;
    }
    .ctrl-select:focus, .ctrl-input:focus {
      border-color: var(--cobalt);
      box-shadow: 0 0 0 2px rgba(37, 99, 235, 0.12);
    }

    .check-label {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      font-size: 12px;
      color: var(--text-secondary);
      cursor: pointer;
      user-select: none;
      padding: 0 4px;
    }

    .btn {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 6px;
      padding: 6px 11px;
      border-radius: 7px;
      font-size: 12.5px;
      font-weight: 600;
      border: 1px solid var(--border-strong);
      background: var(--surface);
      color: var(--text);
      cursor: pointer;
      text-decoration: none;
      transition: background 0.12s ease, border-color 0.12s ease;
    }
    .btn:hover:not(:disabled) {
      background: var(--surface-muted);
      border-color: #94a3b8;
    }
    .btn:disabled {
      opacity: 0.55;
      cursor: not-allowed;
    }
    .btn-primary {
      background: var(--cobalt);
      border-color: var(--cobalt);
      color: #ffffff;
    }
    .btn-primary:hover:not(:disabled) {
      background: #1d4ed8;
      border-color: #1d4ed8;
    }
    .btn-live-on {
      background: var(--emerald-bg);
      border-color: var(--emerald-border);
      color: var(--emerald);
    }

    .top-right {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .sync-status {
      font-size: 12px;
      color: var(--text-dim);
      font-variant-numeric: tabular-nums;
    }

    .dot {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: var(--text-dim);
      display: inline-block;
    }
    .btn-live-on .dot {
      background: var(--emerald);
      animation: pulse-dot 1.8s infinite;
    }
    @keyframes pulse-dot {
      0% { box-shadow: 0 0 0 0 rgba(5, 150, 105, 0.5); }
      70% { box-shadow: 0 0 0 6px rgba(5, 150, 105, 0); }
      100% { box-shadow: 0 0 0 0 rgba(5, 150, 105, 0); }
    }
    @keyframes pulse-amber {
      0% { box-shadow: 0 0 0 0 rgba(217, 119, 6, 0.5); }
      70% { box-shadow: 0 0 0 5px rgba(217, 119, 6, 0); }
      100% { box-shadow: 0 0 0 0 rgba(217, 119, 6, 0); }
    }

    .sidebar {
      background: var(--surface);
      border-right: 1px solid var(--border);
      padding: 14px 12px;
      display: flex;
      flex-direction: column;
      gap: 10px;
      max-height: calc(100vh - 59px);
      position: sticky;
      top: 59px;
      overflow-y: auto;
    }

    .seg-group {
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      background: var(--surface-muted);
      padding: 3px;
      border-radius: 8px;
      border: 1px solid var(--border);
      gap: 2px;
    }
    .seg-btn {
      border: none;
      background: transparent;
      border-radius: 6px;
      padding: 5px 6px;
      font-size: 11.5px;
      font-weight: 600;
      color: var(--text-muted);
      cursor: pointer;
    }
    .seg-btn.active {
      background: var(--surface);
      color: var(--text);
      box-shadow: var(--shadow-sm);
    }

    .run-list {
      display: flex;
      flex-direction: column;
      gap: 6px;
    }

    .run-card {
      border: 1px solid var(--border);
      background: var(--surface);
      border-radius: 9px;
      padding: 9px 11px;
      cursor: pointer;
      transition: border-color 0.12s ease, background 0.12s ease;
    }
    .run-card:hover {
      background: var(--bg);
      border-color: var(--border-strong);
    }
    .run-card.selected {
      background: var(--cobalt-bg);
      border-color: var(--cobalt);
    }

    .run-card-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
    }
    .run-card-id {
      font-weight: 650;
      font-size: 13px;
      color: var(--text);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .run-card-sub {
      font-size: 11.5px;
      color: var(--text-muted);
      margin-top: 4px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
    }

    .pill {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      padding: 2px 7px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 650;
      letter-spacing: 0.02em;
      white-space: nowrap;
      border: 1px solid transparent;
    }
    .pill-emerald { background: var(--emerald-bg); color: var(--emerald); border-color: var(--emerald-border); }
    .pill-amber { background: var(--amber-bg); color: var(--amber); border-color: var(--amber-border); }
    .pill-rose { background: var(--rose-bg); color: var(--rose); border-color: var(--rose-border); }
    .pill-cobalt { background: var(--cobalt-bg); color: var(--cobalt); border-color: var(--cobalt-border); }
    .pill-neutral { background: var(--surface-muted); color: var(--text-muted); border-color: var(--border); }

    .pill-running::before {
      content: "";
      width: 6px;
      height: 6px;
      border-radius: 50%;
      background: var(--amber);
      animation: pulse-amber 1.4s infinite;
    }

    .main {
      padding: 18px 22px 36px;
      max-width: 1480px;
      width: 100%;
      display: flex;
      flex-direction: column;
      gap: 16px;
    }

    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 16px 18px;
      box-shadow: var(--shadow-sm);
    }

    .card-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 12px;
      flex-wrap: wrap;
    }
    .card-title {
      font-size: 13px;
      font-weight: 700;
      color: var(--text);
      margin: 0;
    }
    .card-subtitle {
      font-size: 12px;
      color: var(--text-dim);
    }

    .hero-top {
      display: flex;
      align-items: flex-start;
      justify-content: space-between;
      gap: 12px;
      flex-wrap: wrap;
      margin-bottom: 10px;
    }
    .hero-id {
      font-size: 18px;
      font-weight: 750;
      letter-spacing: -0.02em;
      margin: 0;
      display: flex;
      align-items: center;
      gap: 9px;
      flex-wrap: wrap;
    }
    .hero-verdict {
      background: var(--bg);
      border: 1px solid var(--border);
      border-left: 3px solid var(--emerald);
      border-radius: 8px;
      padding: 10px 13px;
      font-size: 13.5px;
      color: var(--text-secondary);
      margin-bottom: 14px;
    }
    .hero-verdict.refused { border-left-color: var(--rose); background: var(--rose-bg); color: #7f1d1d; }
    .hero-verdict.running { border-left-color: var(--amber); background: var(--amber-bg); color: #78350f; }

    .metric-strip {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 12px;
      padding-top: 12px;
      border-top: 1px solid var(--border);
    }
    .metric-item-label {
      font-size: 11px;
      font-weight: 650;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--text-dim);
      margin-bottom: 3px;
    }
    .metric-item-val {
      font-size: 18px;
      font-weight: 750;
      letter-spacing: -0.02em;
      font-variant-numeric: tabular-nums;
      color: var(--text);
    }
    .metric-item-sub {
      font-size: 11.5px;
      color: var(--text-muted);
      margin-top: 2px;
    }

    .pipeline-strip {
      display: grid;
      grid-template-columns: 1fr 22px 1fr 22px 1fr 22px 1fr;
      gap: 6px;
      align-items: stretch;
    }
    .pipe-arrow {
      display: flex;
      align-items: center;
      justify-content: center;
      color: var(--text-dim);
      font-size: 16px;
      font-weight: 600;
      user-select: none;
    }
    .stage-box {
      border: 1px solid var(--border);
      background: var(--bg);
      border-radius: 9px;
      padding: 11px 12px;
      display: flex;
      flex-direction: column;
      gap: 6px;
      min-width: 0;
    }
    .stage-box.done { background: var(--surface); border-color: var(--emerald-border); }
    .stage-box.active { background: var(--amber-bg); border-color: var(--amber); }
    .stage-box.refused { background: var(--rose-bg); border-color: var(--rose-border); }
    .stage-box.repaired { background: var(--cobalt-bg); border-color: var(--cobalt-border); }

    .stage-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
      flex-wrap: wrap;
    }
    .stage-name {
      font-weight: 700;
      font-size: 13px;
      color: var(--text);
    }
    .stage-text {
      font-size: 12px;
      color: var(--text-muted);
      line-height: 1.45;
    }
    .chip-row {
      display: flex;
      flex-wrap: wrap;
      gap: 4px;
    }
    .chip {
      font-family: var(--mono);
      font-size: 11px;
      background: var(--surface-muted);
      border: 1px solid var(--border);
      border-radius: 5px;
      padding: 1px 6px;
      color: var(--text-secondary);
      max-width: 100%;
      overflow-wrap: anywhere;
    }

    .workspace-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 16px;
      align-items: start;
    }
    .col-stack {
      display: flex;
      flex-direction: column;
      gap: 16px;
      min-width: 0;
    }

    .feed {
      display: flex;
      flex-direction: column;
      gap: 9px;
    }
    .feed-item {
      border: 1px solid var(--border);
      background: var(--bg);
      border-radius: 8px;
      padding: 9px 11px;
    }
    .feed-top {
      display: flex;
      align-items: baseline;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }
    .feed-title {
      font-weight: 600;
      font-size: 12.5px;
      color: var(--text);
    }
    .feed-time {
      font-family: var(--mono);
      font-size: 11px;
      color: var(--text-dim);
      white-space: nowrap;
    }
    .feed-desc {
      font-size: 12.5px;
      color: var(--text-muted);
      margin-top: 3px;
    }

    details.raw-toggle {
      margin-top: 6px;
    }
    details.raw-toggle summary {
      font-size: 11.5px;
      font-weight: 600;
      color: var(--cobalt);
      cursor: pointer;
      user-select: none;
    }

    pre.code {
      margin: 6px 0 0;
      padding: 10px 12px;
      background: #0f172a;
      color: #f1f5f9;
      border-radius: 7px;
      font-family: var(--mono);
      font-size: 11.5px;
      overflow-x: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }

    .bar-list {
      display: flex;
      flex-direction: column;
      gap: 10px;
    }
    .bar-row {
      display: flex;
      flex-direction: column;
      gap: 4px;
    }
    .bar-meta {
      display: flex;
      justify-content: space-between;
      font-size: 12.5px;
      gap: 8px;
    }
    .bar-track {
      height: 9px;
      background: var(--surface-muted);
      border-radius: 999px;
      overflow: hidden;
      border: 1px solid var(--border);
    }
    .bar-fill {
      height: 100%;
      background: var(--cobalt);
      border-radius: 999px;
    }

    .checklist {
      display: flex;
      flex-direction: column;
      gap: 7px;
    }
    .check-row {
      border: 1px solid var(--border);
      background: var(--bg);
      border-radius: 8px;
      padding: 8px 10px;
      display: flex;
      align-items: flex-start;
      gap: 9px;
    }
    .check-icon {
      width: 20px;
      height: 20px;
      border-radius: 50%;
      display: grid;
      place-items: center;
      font-size: 11.5px;
      font-weight: 800;
      flex-shrink: 0;
      margin-top: 1px;
    }
    .check-icon.pass { background: var(--emerald-bg); color: var(--emerald); border: 1px solid var(--emerald-border); }
    .check-icon.fail { background: var(--rose-bg); color: var(--rose); border: 1px solid var(--rose-border); }

    .signoff-quote {
      background: var(--emerald-bg);
      border: 1px solid var(--emerald-border);
      border-radius: 8px;
      padding: 9px 11px;
      font-size: 12px;
      color: #064e3b;
      margin-top: 4px;
    }
    .signoff-quote.rejected {
      background: var(--rose-bg);
      border-color: var(--rose-border);
      color: #7f1d1d;
    }

    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12.5px;
    }
    th, td {
      text-align: left;
      padding: 8px 10px;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }
    th {
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--text-dim);
      background: var(--bg);
    }
    th.sortable { cursor: pointer; user-select: none; }
    th.sortable:hover { color: var(--text); }
    tr:hover td { background: #f8fafc; }
    .num { text-align: right; font-variant-numeric: tabular-nums; }
    .mono { font-family: var(--mono); font-size: 12px; }

    .toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 10px;
      flex-wrap: wrap;
    }
    .pager {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-top: 10px;
      font-size: 12px;
      color: var(--text-muted);
      flex-wrap: wrap;
      gap: 8px;
    }

    .empty-box {
      border: 1px dashed var(--border-strong);
      border-radius: 9px;
      padding: 28px 16px;
      text-align: center;
      color: var(--text-dim);
      background: var(--bg);
      font-size: 13px;
    }

    .toast-err {
      background: var(--rose-bg);
      color: var(--rose);
      border: 1px solid var(--rose-border);
      border-radius: 8px;
      padding: 8px 12px;
      font-size: 12.5px;
      display: none;
    }

    @media (max-width: 1120px) {
      .pipeline-strip { grid-template-columns: 1fr; }
      .pipe-arrow { display: none; }
      .workspace-grid { grid-template-columns: 1fr; }
      .metric-strip { grid-template-columns: repeat(2, 1fr); }
    }
    @media (max-width: 860px) {
      .app { grid-template-columns: 1fr; }
      .sidebar { position: static; max-height: 280px; border-right: none; border-bottom: 1px solid var(--border); }
    }
  </style>
</head>
<body>
  <div class="app">
    <header class="topbar">
      <div class="brand">
        <div class="brand-mark" aria-hidden="true">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">
            <polyline points="20 6 9 17 4 12"></polyline>
          </svg>
        </div>
        <div>
          <span class="brand-title">Verifiable Revenue Squad</span>
          <span class="brand-sub">Audit &amp; Pipeline Monitor</span>
        </div>
      </div>

      <div class="launcher">
        <span class="launcher-label">Run Live</span>
        <select id="scenarioSelect" class="ctrl-select" aria-label="Select scenario">
          <option value="2024-01">2024-01 (Real TLC)</option>
          <option value="2025-01">2025-01 (Real TLC)</option>
          <option value="demo-drift">Demo: Unseen Drift (LLM)</option>
          <option value="demo-refusal">Demo: Breaking Refusal</option>
        </select>
        <label class="check-label">
          <input id="useLlmCheck" type="checkbox" checked />
          <span>Use LLM (gpt-6-luna)</span>
        </label>
        <button id="runLiveBtn" class="btn btn-primary" type="button">Run Live</button>
      </div>

      <div class="top-right">
        <span id="syncStatus" class="sync-status">Connecting…</span>
        <button id="liveToggleBtn" class="btn btn-live-on" type="button">
          <span class="dot"></span>
          <span id="liveToggleLabel">Auto-refresh</span>
        </button>
        <button id="manualRefreshBtn" class="btn" type="button">Refresh</button>
        <a class="btn" href="/walkthrough">Walkthrough Slides</a>
      </div>
    </header>

    <aside class="sidebar">
      <div class="seg-group" role="tablist" aria-label="Filter run source">
        <button class="seg-btn active" data-source-filter="all" type="button">All</button>
        <button class="seg-btn" data-source-filter="live" type="button">Live SQLite</button>
        <button class="seg-btn" data-source-filter="evidence" type="button">Evidence</button>
      </div>
      <input id="sidebarSearch" class="ctrl-input" type="search" placeholder="Filter by ID, month, status…" />
      <div id="runList" class="run-list">
        <div class="empty-box">Loading runs…</div>
      </div>
    </aside>

    <main class="main">
      <div id="launcherAlert" class="toast-err"></div>
      <div id="mainContent">
        <div class="empty-box">Select a run from the left sidebar or launch a live run above.</div>
      </div>
    </main>
  </div>

  <script>
    const state = {
      runs: [],
      selected: null,
      detail: null,
      autoRefresh: true,
      sourceFilter: 'all',
      searchText: '',
      rowsQuery: '',
      rowsBorough: 'ALL',
      rowsSortKey: 'revenue_usd',
      rowsSortDir: 'desc',
      rowsPage: 1,
      rowsPageSize: 100,
      pollTimer: null,
      lastSidebarSig: '',
      lastDetailSig: '',
    };

    const usdFmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const costFmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', minimumFractionDigits: 4, maximumFractionDigits: 6 });
    const intFmt = new Intl.NumberFormat('en-US');

    function esc(val) {
      if (val === null || val === undefined) return '';
      return String(val)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
    }

    function statusTone(status) {
      const s = String(status || '').toUpperCase();
      if (['ACCEPTED', 'COMPATIBLE', 'COMPLETED', 'PASSED', 'DONE'].includes(s)) return 'pill-emerald';
      if (['RUNNING', 'ADAPTED', 'REPAIRED', 'REPAIRING'].includes(s)) return 'pill-amber';
      if (['REFUSED', 'REJECTED', 'BREAKING', 'FAILED'].includes(s)) return 'pill-rose';
      if (['AMBIGUOUS'].includes(s)) return 'pill-cobalt';
      return 'pill-neutral';
    }

    function fmtShortTime(ts) {
      if (!ts) return '—';
      const d = typeof ts === 'number' ? new Date(ts * 1000) : new Date(ts);
      if (Number.isNaN(d.getTime())) return String(ts);
      return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    }

    function fmtFullTime(ts) {
      if (!ts) return '—';
      const d = typeof ts === 'number' ? new Date(ts * 1000) : new Date(ts);
      if (Number.isNaN(d.getTime())) return String(ts);
      return d.toLocaleString();
    }

    function sourceLabel(src) {
      if (src === 'live') return 'Live SQLite';
      if (src === 'runs') return 'Local Runs';
      if (src === 'evidence') return 'Evidence';
      return src || 'Unknown';
    }

    async function fetchJson(url, opts) {
      const res = await fetch(url, { cache: 'no-store', ...(opts || {}) });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
      return data;
    }

    function scheduleNextPoll() {
      if (state.pollTimer) clearTimeout(state.pollTimer);
      if (!state.autoRefresh) return;
      const anyRunning = state.runs.some(r => r.status === 'RUNNING') || (state.detail && state.detail.run && state.detail.run.status === 'RUNNING');
      state.pollTimer = setTimeout(refreshAll, anyRunning ? 500 : 2000);
    }

    async function refreshAll() {
      try {
        const runs = await fetchJson('/api/runs');
        state.runs = Array.isArray(runs) ? runs : [];

        if (!state.selected && state.runs.length > 0) {
          const preferred = state.runs.find(r => r.status === 'RUNNING') || state.runs[0];
          state.selected = { id: preferred.id, source: preferred.source };
        } else if (state.selected) {
          const stillThere = state.runs.some(r => r.id === state.selected.id && r.source === state.selected.source);
          if (!stillThere && state.runs.length > 0) {
            state.selected = { id: state.runs[0].id, source: state.runs[0].source };
          }
        }

        renderSidebar();

        if (state.selected) {
          const qs = new URLSearchParams({ id: state.selected.id, source: state.selected.source });
          const detail = await fetchJson(`/api/run?${qs.toString()}`);
          state.detail = detail;
          const sig = JSON.stringify([
            detail.run.id,
            detail.run.source,
            detail.run.status,
            detail.run.current_stage,
            detail.run.updated_at,
            detail.run.repair_attempts,
            (detail.events || []).length,
            (detail.rows || []).length,
            detail.report && detail.report.verification && detail.report.verification.status,
          ]);
          if (sig !== state.lastDetailSig) {
            state.lastDetailSig = sig;
            renderMain();
          }
        } else {
          state.detail = null;
          state.lastDetailSig = '';
          document.getElementById('mainContent').innerHTML = '<div class="empty-box">No runs found yet. Click <strong>Run Live</strong> above to execute a pipeline run.</div>';
        }

        const fast = state.runs.some(r => r.status === 'RUNNING');
        document.getElementById('syncStatus').textContent = `${fast ? 'Live 0.5s' : 'Synced'} · ${new Date().toLocaleTimeString()}`;
      } catch (err) {
        document.getElementById('syncStatus').textContent = `Sync error: ${err.message}`;
      } finally {
        scheduleNextPoll();
      }
    }

    function renderSidebar(force = false) {
      const q = state.searchText.trim().toLowerCase();
      const filtered = state.runs.filter(r => {
        if (state.sourceFilter === 'live' && r.source === 'evidence') return false;
        if (state.sourceFilter === 'evidence' && r.source !== 'evidence') return false;
        if (!q) return true;
        return [r.id, r.month, r.status, r.current_stage, r.source].some(v => String(v || '').toLowerCase().includes(q));
      });

      const sig = JSON.stringify([filtered.map(r => [r.id, r.source, r.status, r.current_stage, r.updated_at, r.revenue_usd]), state.selected]);
      if (!force && sig === state.lastSidebarSig) return;
      state.lastSidebarSig = sig;

      const listEl = document.getElementById('runList');
      if (!filtered.length) {
        listEl.innerHTML = '<div class="empty-box">No matching runs</div>';
        return;
      }

      listEl.innerHTML = filtered.map(r => {
        const isSel = state.selected && state.selected.id === r.id && state.selected.source === r.source;
        const isRunning = r.status === 'RUNNING';
        const revText = r.revenue_usd !== null && r.revenue_usd !== undefined
          ? usdFmt.format(Number(r.revenue_usd))
          : (r.status === 'REFUSED' ? 'Refused' : r.current_stage);
        return `
          <div class="run-card ${isSel ? 'selected' : ''}" data-run-id="${esc(r.id)}" data-run-source="${esc(r.source)}">
            <div class="run-card-row">
              <span class="run-card-id" title="${esc(r.id)}">${esc(r.id)}</span>
              <span class="pill ${statusTone(r.status)} ${isRunning ? 'pill-running' : ''}">${esc(r.status)}</span>
            </div>
            <div class="run-card-sub">
              <span>${esc(r.month || '—')} · ${esc(sourceLabel(r.source))}</span>
              <span>${esc(fmtShortTime(r.updated_at))}</span>
            </div>
            <div class="run-card-sub">
              <strong style="color:var(--text-secondary);font-variant-numeric:tabular-nums;">${esc(revText)}</strong>
              <span class="mono">${esc(costFmt.format(Number(r.total_cost_usd || 0)))}</span>
            </div>
          </div>
        `;
      }).join('');

      listEl.querySelectorAll('.run-card').forEach(card => {
        card.addEventListener('click', () => {
          state.selected = { id: card.getAttribute('data-run-id'), source: card.getAttribute('data-run-source') };
          state.rowsPage = 1;
          state.lastDetailSig = '';
          renderSidebar(true);
          refreshAll();
        });
      });
    }

    function buildVerdict(run, report) {
      const status = String(run.status || '').toUpperCase();
      const drift = report.drift_decision || report.drift;
      const ver = report.verification;
      const rowsCount = (report.rows || []).length;
      const srcRows = run.source_rows !== null && run.source_rows !== undefined ? intFmt.format(run.source_rows) : 'unknown';
      const rev = run.revenue_usd !== null && run.revenue_usd !== undefined ? usdFmt.format(run.revenue_usd) : '—';

      if (status === 'RUNNING') {
        return {
          tone: 'running',
          text: `Executing pipeline stage ${run.current_stage || 'STARTED'} for ${run.month || 'target month'}. Telemetry updates automatically every 500ms as each agent checkpoints artifacts to SQLite.`,
        };
      }
      if (status === 'REFUSED') {
        const reason = run.refusal_reason || report.refusal_reason || 'Safety or contract gate refused output.';
        return {
          tone: 'refused',
          text: `Safely refused output before publishing: ${reason} Zero unverified financial numbers were emitted.`,
        };
      }

      const checks = ver && Array.isArray(ver.checks) ? ver.checks : [];
      const passedCount = checks.filter(c => c.passed).length;
      const repairs = Number(run.repair_attempts || 0);
      const driftStatus = drift ? String(drift.status || 'COMPATIBLE') : 'COMPATIBLE';
      let driftPhrase = 'Schema matched the revenue contract directly';
      if (driftStatus === 'ADAPTED' && drift && drift.mapping) {
        const pairs = Object.entries(drift.mapping).map(([k, v]) => `${v} → ${k}`).join(', ');
        driftPhrase = `Adapted unseen schema drift (${pairs})`;
      }
      const repairPhrase = repairs > 0 ? `after ${repairs} bounded repair attempt(s)` : 'on the first pass with zero repairs';
      return {
        tone: 'accepted',
        text: `${driftPhrase}. Reconciled ${rev} across ${srcRows} source trips into ${intFmt.format(rowsCount)} borough/zone/payment groups — ${passedCount}/${checks.length || 12} independent DuckDB checks passed ${repairPhrase}.`,
      };
    }

    function translateEvent(ev) {
      const stage = String(ev.stage || '').toUpperCase();
      const name = String(ev.event || '').toUpperCase();
      const p = ev.payload && typeof ev.payload === 'object' ? ev.payload : {};

      if (name === 'RUN_STARTED') {
        return {
          title: `Pipeline started for ${p.month || 'target month'}`,
          desc: p.source ? `Loaded source file ${p.source} into DuckDB read-only view.` : 'Initialized run state and fingerprints.',
        };
      }
      if (name === 'PROFILE_COMPLETED') {
        return {
          title: `Profiler scanned ${intFmt.format(p.rows || 0)} rows across ${p.columns || 0} columns`,
          desc: 'Computed null counts, non-finite checks, distinct estimates, and pickup date bounds.',
        };
      }
      if (name === 'RESUMED_ARTIFACT' || name === 'RESUMED_DRIFT_ARTIFACT' || name === 'RESUMED_COMPLETED_RUN') {
        return {
          title: `Reused checkpointed ${stage.toLowerCase()} artifact`,
          desc: 'Source, month, and contract fingerprints matched — skipped redundant computation.',
        };
      }
      if (stage === 'DRIFT' && ['COMPATIBLE', 'ADAPTED', 'AMBIGUOUS', 'BREAKING'].includes(name)) {
        const reasons = Array.isArray(p.reasons) && p.reasons.length ? p.reasons.join(' ') : 'All contract columns matched.';
        const toolCount = Array.isArray(p.tool_calls) ? p.tool_calls.length : 0;
        return {
          title: `Drift Analyst classified schema as ${name}${toolCount ? ` (${toolCount} tool calls)` : ''}`,
          desc: reasons,
        };
      }
      if (name === 'BUILDER_TOOLS') {
        const n = Array.isArray(p.tool_calls) ? p.tool_calls.length : 0;
        return {
          title: `Query Builder inspected canonical view (${n} tool call${n === 1 ? '' : 's'})`,
          desc: 'Verified groupable dimensions and column availability before issuing SQL.',
        };
      }
      if (name === 'QUERY_ATTEMPT') {
        return {
          title: `Query Builder executed DuckDB aggregation (attempt #${(p.attempt ?? 0) + 1})`,
          desc: p.cached ? 'Loaded cached query result matching pipeline fingerprint.' : 'Aggregated reportable_trips by pickup_borough, pickup_zone, and payment_type.',
        };
      }
      if (name === 'QUERY_OUTPUT_CHECKPOINTED') {
        return {
          title: `Checkpointed ${intFmt.format(p.groups || 0)} grouped output rows`,
          desc: 'Saved intermediate query results to durable SQLite state.',
        };
      }
      if (stage === 'VERIFY' && (name === 'ACCEPTED' || name === 'REJECTED')) {
        const m = p.metrics || {};
        return {
          title: `Independent Verifier ${name} output`,
          desc: p.audit_summary || (m.revenue_usd !== undefined ? `Reconciled ${usdFmt.format(m.revenue_usd)} across ${intFmt.format(m.source_rows || 0)} rows.` : 'Completed independent DuckDB audit.'),
        };
      }
      if (name === 'REPAIR_REQUESTED' || name === 'BUILDER_REBUILT_CANONICAL_PLAN') {
        return {
          title: `Repair loop step #${p.attempt || 1} (${name.toLowerCase().replace(/_/g, ' ')})`,
          desc: Array.isArray(p.feedback) ? p.feedback.join('; ') : 'Rebuilt canonical projection and re-submitted for verification.',
        };
      }
      if (name === 'REPORT_ACCEPTED') {
        return {
          title: `Published verified report (${usdFmt.format(p.revenue_usd || 0)})`,
          desc: `Wrote ${intFmt.format(p.groups || 0)} revenue groups to report.json, CSV, and trace.json.`,
        };
      }
      if (name === 'REPORT_REFUSED') {
        return {
          title: 'Pipeline refused to publish unverified report',
          desc: p.reason || 'Contract or verification gate rejected the output.',
        };
      }
      return {
        title: `${stage}: ${name}`,
        desc: Object.keys(p).length ? JSON.stringify(p).slice(0, 140) : 'Stage checkpoint recorded.',
      };
    }

    function renderPipelineStrip(run, report, trace) {
      const stage = String(run.current_stage || '').toUpperCase();
      const status = String(run.status || '').toUpperCase();
      const isRunning = status === 'RUNNING';
      const profile = report.profile || null;
      const drift = report.drift_decision || report.drift || null;
      const ver = report.verification || null;
      const repairs = Number(run.repair_attempts || 0);
      const events = Array.isArray(trace) ? trace : [];
      const hasQueryEv = events.some(e => e.stage === 'QUERY');

      const profDone = Boolean(profile) || ['PROFILED', 'DRIFT_CHECKED', 'CANONICALIZED', 'REPAIRING', 'COMPLETED', 'REFUSED'].includes(stage);
      const driftDone = Boolean(drift) || ['DRIFT_CHECKED', 'CANONICALIZED', 'REPAIRING', 'COMPLETED', 'REFUSED'].includes(stage);
      const driftBad = drift && !['COMPATIBLE', 'ADAPTED'].includes(String(drift.status || '').toUpperCase());
      const queryDone = Boolean(report.generated_sql) || hasQueryEv || ['COMPLETED'].includes(stage);
      const verDone = Boolean(ver) || status === 'ACCEPTED';
      const verBad = ver && String(ver.status || '').toUpperCase() === 'REJECTED';

      const mappingChips = drift && drift.mapping
        ? Object.entries(drift.mapping).map(([k, v]) => `<span class="chip">${esc(v)} → ${esc(k)}</span>`).join('')
        : '';

      const checks = ver && Array.isArray(ver.checks) ? ver.checks : [];
      const passedChecks = checks.filter(c => c.passed).length;

      const s1Class = profDone ? 'done' : (isRunning ? 'active' : '');
      const s2Class = driftBad ? 'refused' : (driftDone ? 'done' : (isRunning && profDone ? 'active' : ''));
      const s3Class = (isRunning && (stage === 'REPAIRING' || (driftDone && !driftBad && !queryDone)))
        ? 'active'
        : (repairs > 0 ? 'repaired' : (queryDone ? 'done' : ''));
      const s4Class = verBad ? 'refused' : (verDone ? 'done' : (isRunning && queryDone ? 'active' : ''));

      const profileText = profile
        ? `DuckDB scan: ${intFmt.format(profile.row_count || 0)} rows, ${(profile.columns || []).length} cols, ${intFmt.format(profile.out_of_month_rows || 0)} out-of-month.`
        : 'Scanning Parquet metadata, nulls, NaN/Inf, and pickup window.';

      const driftText = drift
        ? `${drift.llm_used ? `OpenAI tool loop (${(drift.tool_calls || []).length} calls)` : 'Deterministic rules'} → ${(drift.reasons && drift.reasons[0]) || 'All required contract columns verified.'}`
        : (status === 'REFUSED' ? 'Halted prior to drift check.' : 'Validating schema against contract.');

      const queryText = report.generated_sql
        ? `Generated DuckDB aggregation (${repairs}/2 repairs used).`
        : (driftBad ? 'Skipped because schema drift was breaking.' : 'Building canonical_trips view and revenue SQL.');

      const verText = ver
        ? `Isolated DuckDB checks: ${passedChecks}/${checks.length} passed, raw COUNT/SUM reconciled.`
        : (driftBad || status === 'REFUSED' ? 'Not run due to earlier refusal.' : 'Recomputing independent totals for sign-off.');

      return `
        <div class="card">
          <div class="card-header">
            <h2 class="card-title">4-Stage Agent Pipeline</h2>
            <span class="card-subtitle">Input → Action → Result across isolated agents</span>
          </div>
          <div class="pipeline-strip">
            <div class="stage-box ${s1Class}">
              <div class="stage-head">
                <span class="stage-name">1. Profiler</span>
                <span class="pill ${profDone ? 'pill-emerald' : (isRunning ? 'pill-amber pill-running' : 'pill-neutral')}">${profDone ? 'Done' : (isRunning ? 'Running' : 'Pending')}</span>
              </div>
              <div class="stage-text">${esc(profileText)}</div>
            </div>

            <div class="pipe-arrow" aria-hidden="true">→</div>

            <div class="stage-box ${s2Class}">
              <div class="stage-head">
                <span class="stage-name">2. Drift Analyst</span>
                <span class="pill ${drift ? statusTone(drift.status) : (isRunning && profDone ? 'pill-amber pill-running' : 'pill-neutral')}">${esc(drift ? drift.status : (isRunning && profDone ? 'Running' : 'Pending'))}</span>
              </div>
              <div class="stage-text">${esc(driftText)}</div>
              ${mappingChips ? `<div class="chip-row">${mappingChips}</div>` : ''}
            </div>

            <div class="pipe-arrow" aria-hidden="true">→</div>

            <div class="stage-box ${s3Class}">
              <div class="stage-head">
                <span class="stage-name">3. Query Builder</span>
                <span class="pill ${repairs > 0 ? 'pill-amber' : (queryDone ? 'pill-emerald' : (s3Class === 'active' ? 'pill-amber pill-running' : 'pill-neutral'))}">${repairs > 0 ? `Repaired ${repairs}x` : (queryDone ? 'SQL Ready' : (driftBad ? 'Skipped' : 'Pending'))}</span>
              </div>
              <div class="stage-text">${esc(queryText)}</div>
              ${report.generated_sql ? `
                <details class="raw-toggle">
                  <summary>View SQL</summary>
                  <pre class="code">${esc(report.generated_sql)}</pre>
                </details>
              ` : ''}
            </div>

            <div class="pipe-arrow" aria-hidden="true">→</div>

            <div class="stage-box ${s4Class}">
              <div class="stage-head">
                <span class="stage-name">4. Independent Verifier</span>
                <span class="pill ${ver ? statusTone(ver.status) : (s4Class === 'active' ? 'pill-amber pill-running' : 'pill-neutral')}">${esc(ver ? ver.status : (driftBad || status === 'REFUSED' ? 'Blocked' : 'Pending'))}</span>
              </div>
              <div class="stage-text">${esc(verText)}</div>
              ${ver && ver.audit_summary ? `<div class="signoff-quote ${verBad ? 'rejected' : ''}">“${esc(ver.audit_summary)}”</div>` : ''}
            </div>
          </div>
        </div>
      `;
    }

    function renderPaymentChart(rows) {
      if (!rows || !rows.length) {
        return '<div class="empty-box">No grouped payment rows emitted for this run.</div>';
      }
      const byPay = new Map();
      for (const r of rows) {
        const key = String(r.payment_type || 'Unknown');
        const cur = byPay.get(key) || { payment: key, revenue: 0, trips: 0 };
        cur.revenue += Number(r.revenue_usd || 0);
        cur.trips += Number(r.trip_count || 0);
        byPay.set(key, cur);
      }
      const items = Array.from(byPay.values()).sort((a, b) => b.revenue - a.revenue);
      const totalPos = items.reduce((s, x) => s + Math.max(0, x.revenue), 0) || 1;
      const maxAbs = Math.max(...items.map(x => Math.abs(x.revenue)), 1);

      return `
        <div class="bar-list">
          ${items.map(item => {
            const pct = (Math.max(0, item.revenue) / totalPos) * 100;
            const widthPct = Math.max(2, (Math.abs(item.revenue) / maxAbs) * 100);
            const barColor = item.revenue < 0 ? 'var(--rose)' : 'var(--cobalt)';
            return `
              <div class="bar-row">
                <div class="bar-meta">
                  <strong>${esc(item.payment)}</strong>
                  <span class="mono">${esc(usdFmt.format(item.revenue))} · ${pct.toFixed(1)}% · ${intFmt.format(item.trips)} trips</span>
                </div>
                <div class="bar-track">
                  <div class="bar-fill" style="width:${widthPct.toFixed(1)}%;background:${barColor};"></div>
                </div>
              </div>
            `;
          }).join('')}
        </div>
      `;
    }

    function renderActivityFeed(trace) {
      if (!trace || !trace.length) {
        return '<div class="empty-box">Waiting for first agent event…</div>';
      }
      const baseTs = Number(trace[0].timestamp || 0);
      return `
        <div class="feed">
          ${trace.map((ev, idx) => {
            const info = translateEvent(ev);
            const ts = Number(ev.timestamp || 0);
            const delta = baseTs && ts ? ` (+${(ts - baseTs).toFixed(2)}s)` : '';
            return `
              <div class="feed-item">
                <div class="feed-top">
                  <span class="feed-title">${idx + 1}. ${esc(info.title)}</span>
                  <span class="feed-time">${esc(fmtShortTime(ev.timestamp))}${esc(delta)}</span>
                </div>
                <div class="feed-desc">${esc(info.desc)}</div>
                <details class="raw-toggle">
                  <summary>Raw JSON</summary>
                  <pre class="code">${esc(JSON.stringify(ev, null, 2))}</pre>
                </details>
              </div>
            `;
          }).join('')}
        </div>
      `;
    }

    function renderVerifierChecklist(verification) {
      if (!verification) {
        return '<div class="empty-box">Independent Verifier checks have not run yet (or run was refused at Drift stage).</div>';
      }
      const checks = Array.isArray(verification.checks) ? verification.checks : [];
      if (!checks.length) {
        return '<div class="empty-box">No verification checks recorded.</div>';
      }
      return `
        <div class="checklist">
          ${checks.map(c => {
            const actualStr = c.actual !== null && c.actual !== undefined
              ? (typeof c.actual === 'object' ? JSON.stringify(c.actual) : String(c.actual))
              : '';
            return `
              <div class="check-row">
                <div class="check-icon ${c.passed ? 'pass' : 'fail'}">${c.passed ? '✓' : '✕'}</div>
                <div style="min-width:0;flex:1;">
                  <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;">
                    <strong class="mono">${esc(c.name)}</strong>
                    <span class="pill ${c.passed ? 'pill-emerald' : 'pill-rose'}">${c.passed ? 'PASS' : 'FAIL'}</span>
                  </div>
                  <div style="font-size:12px;color:var(--text-muted);margin-top:2px;">${esc(c.detail)}</div>
                  ${actualStr ? `<div class="mono" style="font-size:11px;color:var(--text-dim);margin-top:3px;overflow-wrap:anywhere;">observed: ${esc(actualStr)}</div>` : ''}
                </div>
              </div>
            `;
          }).join('')}
        </div>
      `;
    }

    function renderMappingAndSchema(drift, profile) {
      if (!drift && !profile) {
        return '<div class="empty-box">Schema profile and column mapping will appear here once Profiler completes.</div>';
      }
      const mapping = drift && drift.mapping ? Object.entries(drift.mapping) : [];
      const toolCalls = drift && Array.isArray(drift.tool_calls) ? drift.tool_calls : [];
      const cols = profile && Array.isArray(profile.columns) ? profile.columns : [];

      return `
        ${drift ? `
          <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px;flex-wrap:wrap;">
            <span class="pill ${statusTone(drift.status)}">${esc(drift.status)}</span>
            <span class="pill pill-neutral">${drift.llm_used ? 'OpenAI Tool Loop' : 'Deterministic Alias Match'}</span>
          </div>
          ${Array.isArray(drift.reasons) && drift.reasons.length ? `<ul style="margin:0 0 10px 18px;padding:0;font-size:12px;color:var(--text-muted);">${drift.reasons.map(r => `<li>${esc(r)}</li>`).join('')}</ul>` : ''}
          <table style="margin-bottom:12px;">
            <thead><tr><th>Contract Field</th><th>Source Column</th></tr></thead>
            <tbody>
              ${mapping.length ? mapping.map(([k, v]) => `<tr><td class="mono">${esc(k)}</td><td class="mono">${esc(v)}</td></tr>`).join('') : '<tr><td colspan="2" style="color:var(--text-dim);">No mapping recorded</td></tr>'}
            </tbody>
          </table>
        ` : ''}

        ${toolCalls.length ? `
          <div style="margin-bottom:12px;">
            <div style="font-size:11.5px;font-weight:700;color:var(--text-dim);text-transform:uppercase;margin-bottom:6px;">DriftAgent Tool Calls (${toolCalls.length})</div>
            <div class="chip-row">
              ${toolCalls.map((tc, i) => `
                <details class="raw-toggle" style="margin:0;">
                  <summary class="chip" style="list-style:none;cursor:pointer;">#${i + 1} ${esc(tc.tool)}${tc.arguments && tc.arguments.column_name ? `(${esc(tc.arguments.column_name)})` : ''}</summary>
                  <pre class="code">${esc(JSON.stringify(tc, null, 2))}</pre>
                </details>
              `).join('')}
            </div>
          </div>
        ` : ''}

        ${cols.length ? `
          <details class="raw-toggle">
            <summary>Inspect Profiled Parquet Columns (${cols.length} columns · ${intFmt.format(profile.row_count || 0)} rows)</summary>
            <div style="overflow-x:auto;margin-top:8px;">
              <table>
                <thead><tr><th>Column</th><th>Type</th><th class="num">Null %</th><th>Min .. Max</th></tr></thead>
                <tbody>
                  ${cols.map(c => `
                    <tr>
                      <td class="mono">${esc(c.name)}</td>
                      <td class="mono">${esc(c.logical_type)}</td>
                      <td class="num">${Number(c.null_pct || 0).toFixed(2)}%</td>
                      <td class="mono">${esc(c.min_value ?? '—')} .. ${esc(c.max_value ?? '—')}</td>
                    </tr>
                  `).join('')}
                </tbody>
              </table>
            </div>
          </details>
        ` : ''}
      `;
    }

    function getFilteredRows(rows) {
      const q = state.rowsQuery.trim().toLowerCase();
      const filtered = rows.filter(r => {
        if (state.rowsBorough !== 'ALL' && String(r.pickup_borough || '') !== state.rowsBorough) return false;
        if (!q) return true;
        return [r.pickup_borough, r.pickup_zone, r.payment_type].some(v => String(v || '').toLowerCase().includes(q));
      });
      const key = state.rowsSortKey;
      const dir = state.rowsSortDir === 'asc' ? 1 : -1;
      filtered.sort((a, b) => {
        if (key === 'revenue_usd' || key === 'trip_count') {
          return (Number(a[key] || 0) - Number(b[key] || 0)) * dir;
        }
        return String(a[key] || '').localeCompare(String(b[key] || '')) * dir;
      });
      return filtered;
    }

    function renderBreakdownSection(run, rows) {
      const dlBase = `/api/download?id=${encodeURIComponent(run.id)}&source=${encodeURIComponent(run.source)}`;
      const downloads = `
        <div style="display:flex;gap:6px;flex-wrap:wrap;">
          ${rows.length ? `<a class="btn" href="${dlBase}&type=csv">Download CSV</a>` : ''}
          <a class="btn" href="${dlBase}&type=report">Report JSON</a>
          <a class="btn" href="${dlBase}&type=trace">Trace JSON</a>
        </div>
      `;

      if (!rows || !rows.length) {
        return `
          <div class="card">
            <div class="card-header">
              <h2 class="card-title">Pickup Zone &amp; Payment Breakdown</h2>
              ${downloads}
            </div>
            <div class="empty-box">No grouped zone/payment rows emitted for this run.</div>
          </div>
        `;
      }

      const boroughs = Array.from(new Set(rows.map(r => r.pickup_borough).filter(Boolean))).sort();
      const filtered = getFilteredRows(rows);
      const totalPages = Math.max(1, Math.ceil(filtered.length / state.rowsPageSize));
      if (state.rowsPage > totalPages) state.rowsPage = totalPages;
      const start = (state.rowsPage - 1) * state.rowsPageSize;
      const pageRows = filtered.slice(start, start + state.rowsPageSize);
      const revSum = filtered.reduce((s, r) => s + Number(r.revenue_usd || 0), 0);
      const tripSum = filtered.reduce((s, r) => s + Number(r.trip_count || 0), 0);
      const arrow = (col) => state.rowsSortKey === col ? (state.rowsSortDir === 'asc' ? ' ▲' : ' ▼') : '';

      return `
        <div class="card" id="breakdownCard">
          <div class="card-header">
            <div>
              <h2 class="card-title">Pickup Zone &amp; Payment Breakdown (${intFmt.format(rows.length)} groups)</h2>
              <div class="card-subtitle">Matching: ${intFmt.format(filtered.length)} groups · ${usdFmt.format(revSum)} · ${intFmt.format(tripSum)} trips</div>
            </div>
            ${downloads}
          </div>

          <div class="toolbar">
            <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center;">
              <input id="revSearchInput" class="ctrl-input" type="search" value="${esc(state.rowsQuery)}" placeholder="Search borough, zone, payment…" />
              <select id="revBoroughSelect" class="ctrl-select">
                <option value="ALL">All Boroughs (${boroughs.length})</option>
                ${boroughs.map(b => `<option value="${esc(b)}" ${state.rowsBorough === b ? 'selected' : ''}>${esc(b)}</option>`).join('')}
              </select>
            </div>
          </div>

          <div style="overflow-x:auto;">
            <table>
              <thead>
                <tr>
                  <th class="sortable" data-sort="pickup_borough">Borough${arrow('pickup_borough')}</th>
                  <th class="sortable" data-sort="pickup_zone">Pickup Zone${arrow('pickup_zone')}</th>
                  <th class="sortable" data-sort="payment_type">Payment Type${arrow('payment_type')}</th>
                  <th class="sortable num" data-sort="revenue_usd">Revenue (USD)${arrow('revenue_usd')}</th>
                  <th class="sortable num" data-sort="trip_count">Trip Count${arrow('trip_count')}</th>
                </tr>
              </thead>
              <tbody>
                ${pageRows.map(r => `
                  <tr>
                    <td>${esc(r.pickup_borough)}</td>
                    <td>${esc(r.pickup_zone)}</td>
                    <td>${esc(r.payment_type)}</td>
                    <td class="num mono">${esc(usdFmt.format(Number(r.revenue_usd || 0)))}</td>
                    <td class="num mono">${esc(intFmt.format(Number(r.trip_count || 0)))}</td>
                  </tr>
                `).join('')}
              </tbody>
            </table>
          </div>

          <div class="pager">
            <span>Showing ${filtered.length ? start + 1 : 0}–${Math.min(start + state.rowsPageSize, filtered.length)} of ${intFmt.format(filtered.length)}</span>
            <div style="display:flex;gap:6px;align-items:center;">
              <button id="revPrevBtn" class="btn" type="button" ${state.rowsPage <= 1 ? 'disabled' : ''}>Prev</button>
              <span>Page ${state.rowsPage} / ${totalPages}</span>
              <button id="revNextBtn" class="btn" type="button" ${state.rowsPage >= totalPages ? 'disabled' : ''}>Next</button>
            </div>
          </div>
        </div>
      `;
    }

    function bindBreakdownHandlers(run, rows) {
      const searchEl = document.getElementById('revSearchInput');
      if (searchEl) {
        searchEl.addEventListener('input', (e) => {
          state.rowsQuery = e.target.value;
          state.rowsPage = 1;
          rerenderBreakdownOnly(run, rows);
          const nextEl = document.getElementById('revSearchInput');
          if (nextEl) {
            nextEl.focus();
            nextEl.setSelectionRange(nextEl.value.length, nextEl.value.length);
          }
        });
      }
      const boroughEl = document.getElementById('revBoroughSelect');
      if (boroughEl) {
        boroughEl.addEventListener('change', (e) => {
          state.rowsBorough = e.target.value;
          state.rowsPage = 1;
          rerenderBreakdownOnly(run, rows);
        });
      }
      document.querySelectorAll('#breakdownCard th.sortable').forEach(th => {
        th.addEventListener('click', () => {
          const key = th.getAttribute('data-sort');
          if (state.rowsSortKey === key) {
            state.rowsSortDir = state.rowsSortDir === 'asc' ? 'desc' : 'asc';
          } else {
            state.rowsSortKey = key;
            state.rowsSortDir = (key === 'revenue_usd' || key === 'trip_count') ? 'desc' : 'asc';
          }
          state.rowsPage = 1;
          rerenderBreakdownOnly(run, rows);
        });
      });
      const prevBtn = document.getElementById('revPrevBtn');
      const nextBtn = document.getElementById('revNextBtn');
      if (prevBtn) prevBtn.addEventListener('click', () => { state.rowsPage = Math.max(1, state.rowsPage - 1); rerenderBreakdownOnly(run, rows); });
      if (nextBtn) nextBtn.addEventListener('click', () => {
        const total = Math.max(1, Math.ceil(getFilteredRows(rows).length / state.rowsPageSize));
        state.rowsPage = Math.min(total, state.rowsPage + 1);
        rerenderBreakdownOnly(run, rows);
      });
    }

    function rerenderBreakdownOnly(run, rows) {
      const container = document.getElementById('breakdownHost');
      if (!container) return;
      container.innerHTML = renderBreakdownSection(run, rows);
      bindBreakdownHandlers(run, rows);
    }

    function renderMain() {
      const detail = state.detail;
      if (!detail || !detail.run) return;
      const run = detail.run;
      const report = detail.report || {};
      const trace = detail.trace || detail.events || [];
      const rows = detail.rows || report.rows || [];
      const usage = report.llm_usage || {};
      const drift = report.drift_decision || report.drift || null;
      const verification = report.verification || null;
      const profile = report.profile || null;
      const verdict = buildVerdict(run, report);

      const llmCalls = Number(run.llm_calls || usage.llm_calls || 0);
      const modelText = report.model || usage.model || (llmCalls > 0 ? `LLM · ${llmCalls} calls` : 'Deterministic (no LLM)');
      const revDisplay = run.revenue_usd !== null && run.revenue_usd !== undefined ? usdFmt.format(Number(run.revenue_usd)) : '—';
      const rowsDisplay = run.source_rows !== null && run.source_rows !== undefined ? intFmt.format(Number(run.source_rows)) : '—';
      const checksCount = verification && Array.isArray(verification.checks) ? verification.checks.length : 0;
      const passedCount = verification && Array.isArray(verification.checks) ? verification.checks.filter(c => c.passed).length : 0;

      document.getElementById('mainContent').innerHTML = `
        <section class="card">
          <div class="hero-top">
            <div>
              <h1 class="hero-id">
                <span>${esc(run.id)}</span>
                <span class="pill ${statusTone(run.status)} ${run.status === 'RUNNING' ? 'pill-running' : ''}">${esc(run.status)}</span>
                <span class="pill pill-neutral">${esc(run.month || 'No month')}</span>
                <span class="pill pill-cobalt">${esc(modelText)}</span>
              </h1>
              <div class="card-subtitle" style="margin-top:4px;">
                Source: <strong>${esc(sourceLabel(run.source))}</strong> · Stage: <span class="mono">${esc(run.current_stage)}</span> · Updated: ${esc(fmtFullTime(run.updated_at))}
              </div>
            </div>
            <div class="mono" style="font-size:13px;font-weight:700;color:var(--text-secondary);">
              Cost: ${esc(costFmt.format(Number(run.total_cost_usd || 0)))}
            </div>
          </div>

          <div class="hero-verdict ${verdict.tone}">${esc(verdict.text)}</div>

          <div class="metric-strip">
            <div>
              <div class="metric-item-label">Total Revenue</div>
              <div class="metric-item-val">${esc(revDisplay)}</div>
              <div class="metric-item-sub">${rows.length ? `${intFmt.format(rows.length)} output groups` : 'No output table'}</div>
            </div>
            <div>
              <div class="metric-item-label">Trips / Rows</div>
              <div class="metric-item-val">${esc(rowsDisplay)}</div>
              <div class="metric-item-sub">${profile ? `${(profile.columns || []).length} source columns` : 'Awaiting profile'}</div>
            </div>
            <div>
              <div class="metric-item-label">Repairs</div>
              <div class="metric-item-val">${intFmt.format(run.repair_attempts || 0)} / 2</div>
              <div class="metric-item-sub">${(run.repair_attempts || 0) > 0 ? 'Self-healing triggered' : 'Clean first pass'}</div>
            </div>
            <div>
              <div class="metric-item-label">LLM Cost &amp; Steps</div>
              <div class="metric-item-val">${esc(costFmt.format(Number(run.total_cost_usd || 0)))}</div>
              <div class="metric-item-sub">${intFmt.format(run.step_count || 0)} steps · ${intFmt.format(run.total_tokens || 0)} tokens</div>
            </div>
          </div>
        </section>

        ${renderPipelineStrip(run, report, trace)}

        <div class="workspace-grid">
          <div class="col-stack">
            <section class="card">
              <div class="card-header">
                <h2 class="card-title">What Happened Step-by-Step</h2>
                <span class="card-subtitle">${trace.length} live events</span>
              </div>
              ${renderActivityFeed(trace)}
            </section>

            <section class="card">
              <div class="card-header">
                <h2 class="card-title">Revenue by Payment Type</h2>
                <span class="card-subtitle">Share of total reported revenue</span>
              </div>
              ${renderPaymentChart(rows)}
            </section>
          </div>

          <div class="col-stack">
            <section class="card">
              <div class="card-header">
                <h2 class="card-title">Independent Verifier Checks ${checksCount ? `(${passedCount}/${checksCount})` : ''}</h2>
                <span class="card-subtitle">Isolated DuckDB reconciliation</span>
              </div>
              ${renderVerifierChecklist(verification)}
            </section>

            <section class="card">
              <div class="card-header">
                <h2 class="card-title">Column Mapping &amp; Schema Profile</h2>
                <span class="card-subtitle">Contract binding &amp; tool inspection</span>
              </div>
              ${renderMappingAndSchema(drift, profile)}
            </section>
          </div>
        </div>

        <div id="breakdownHost">
          ${renderBreakdownSection(run, rows)}
        </div>
      `;

      bindBreakdownHandlers(run, rows);
    }

    document.getElementById('runLiveBtn').addEventListener('click', async () => {
      const btn = document.getElementById('runLiveBtn');
      const alertEl = document.getElementById('launcherAlert');
      const scenario = document.getElementById('scenarioSelect').value;
      const useLlm = document.getElementById('useLlmCheck').checked;
      alertEl.style.display = 'none';
      btn.disabled = true;
      btn.textContent = 'Starting…';
      try {
        const res = await fetchJson('/api/trigger', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ scenario, use_llm: useLlm }),
        });
        state.selected = { id: res.run_id, source: res.source || 'live' };
        state.sourceFilter = 'all';
        document.querySelectorAll('.seg-btn').forEach(b => b.classList.toggle('active', b.getAttribute('data-source-filter') === 'all'));
        state.lastDetailSig = '';
        await refreshAll();
      } catch (err) {
        alertEl.textContent = `Could not start run: ${err.message}`;
        alertEl.style.display = 'block';
      } finally {
        btn.disabled = false;
        btn.textContent = 'Run Live';
      }
    });

    document.querySelectorAll('.seg-btn').forEach(btn => {
      btn.addEventListener('click', () => {
        state.sourceFilter = btn.getAttribute('data-source-filter');
        document.querySelectorAll('.seg-btn').forEach(b => b.classList.toggle('active', b === btn));
        renderSidebar(true);
      });
    });

    document.getElementById('sidebarSearch').addEventListener('input', (e) => {
      state.searchText = e.target.value;
      renderSidebar(true);
    });

    document.getElementById('liveToggleBtn').addEventListener('click', () => {
      state.autoRefresh = !state.autoRefresh;
      const btn = document.getElementById('liveToggleBtn');
      const lbl = document.getElementById('liveToggleLabel');
      btn.classList.toggle('btn-live-on', state.autoRefresh);
      lbl.textContent = state.autoRefresh ? 'Auto-refresh' : 'Paused';
      scheduleNextPoll();
    });

    document.getElementById('manualRefreshBtn').addEventListener('click', refreshAll);

    refreshAll();
  </script>
</body>
</html>
"""


WALKTHROUGH_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Architecture &amp; Code Walkthrough — Verifiable Revenue Squad</title>
  <style>
    :root {
      --bg: #f8fafc;
      --surface: #ffffff;
      --surface-muted: #f1f5f9;
      --border: #e2e8f0;
      --border-strong: #cbd5e1;
      --text: #0f172a;
      --text-secondary: #334155;
      --text-muted: #475569;
      --text-dim: #64748b;
      --emerald: #059669;
      --emerald-bg: #ecfdf5;
      --emerald-border: #a7f3d0;
      --amber: #d97706;
      --amber-bg: #fffbeb;
      --amber-border: #fde68a;
      --rose: #dc2626;
      --rose-bg: #fef2f2;
      --rose-border: #fecaca;
      --cobalt: #2563eb;
      --cobalt-bg: #eff6ff;
      --cobalt-border: #bfdbfe;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      --sans: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      --radius: 10px;
      --shadow-sm: 0 1px 2px rgba(15, 23, 42, 0.04);
    }

    * { box-sizing: border-box; }
    html, body {
      margin: 0;
      padding: 0;
      background: var(--bg);
      color: var(--text);
      font-family: var(--sans);
      font-size: 14px;
      line-height: 1.55;
      -webkit-font-smoothing: antialiased;
    }

    .topbar {
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      padding: 11px 24px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 14px;
      flex-wrap: wrap;
      position: sticky;
      top: 0;
      z-index: 30;
    }

    .top-left {
      display: flex;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
    }

    .top-right {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .title-text {
      font-weight: 700;
      font-size: 14.5px;
      letter-spacing: -0.015em;
    }

    .btn {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 6px;
      padding: 6px 12px;
      border-radius: 7px;
      font-size: 12.5px;
      font-weight: 600;
      border: 1px solid var(--border-strong);
      background: var(--surface);
      color: var(--text);
      cursor: pointer;
      text-decoration: none;
      transition: background 0.12s ease, border-color 0.12s ease;
    }
    .btn:hover:not(:disabled) {
      background: var(--surface-muted);
      border-color: #94a3b8;
    }
    .btn:disabled { opacity: 0.45; cursor: not-allowed; }
    .btn-primary {
      background: var(--cobalt);
      border-color: var(--cobalt);
      color: #ffffff;
    }
    .btn-primary:hover:not(:disabled) {
      background: #1d4ed8;
      border-color: #1d4ed8;
    }

    .progress-label {
      font-size: 12.5px;
      font-weight: 650;
      color: var(--text-muted);
      font-variant-numeric: tabular-nums;
      padding: 0 6px;
    }

    .deck-shell {
      max-width: 1220px;
      margin: 0 auto;
      padding: 18px 22px 44px;
    }

    .pill-nav {
      display: flex;
      gap: 6px;
      flex-wrap: wrap;
      margin-bottom: 18px;
    }
    .slide-pill {
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--text-muted);
      border-radius: 999px;
      padding: 6px 13px;
      font-size: 12.5px;
      font-weight: 600;
      cursor: pointer;
      transition: all 0.12s ease;
    }
    .slide-pill:hover {
      border-color: var(--border-strong);
      color: var(--text);
    }
    .slide-pill.active {
      background: var(--cobalt-bg);
      border-color: var(--cobalt);
      color: var(--cobalt);
    }

    .slide { display: none; }
    .slide.active { display: block; }

    .slide-header {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px 22px;
      margin-bottom: 16px;
      box-shadow: var(--shadow-sm);
    }
    .slide-kicker {
      font-size: 11.5px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--cobalt);
      margin-bottom: 4px;
    }
    .slide-title {
      font-size: 22px;
      font-weight: 750;
      letter-spacing: -0.025em;
      margin: 0 0 6px;
      color: var(--text);
    }
    .slide-lead {
      margin: 0;
      color: var(--text-muted);
      font-size: 14px;
      max-width: 920px;
    }

    .grid-2 {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 14px;
      margin-bottom: 14px;
    }
    .grid-3 {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 14px;
      margin-bottom: 14px;
    }
    .grid-4 {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 12px;
      margin-bottom: 14px;
    }

    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 16px 18px;
      box-shadow: var(--shadow-sm);
    }
    .card h3 {
      margin: 0 0 8px;
      font-size: 14.5px;
      font-weight: 700;
      color: var(--text);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      flex-wrap: wrap;
    }
    .card p {
      margin: 0 0 8px;
      color: var(--text-secondary);
      font-size: 13px;
    }
    .card ul {
      margin: 6px 0 0;
      padding-left: 18px;
      color: var(--text-secondary);
      font-size: 13px;
    }
    .card li { margin-bottom: 5px; }

    .badge {
      display: inline-flex;
      align-items: center;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 700;
      border: 1px solid transparent;
      white-space: nowrap;
    }
    .b-emerald { background: var(--emerald-bg); color: var(--emerald); border-color: var(--emerald-border); }
    .b-amber { background: var(--amber-bg); color: var(--amber); border-color: var(--amber-border); }
    .b-rose { background: var(--rose-bg); color: var(--rose); border-color: var(--rose-border); }
    .b-cobalt { background: var(--cobalt-bg); color: var(--cobalt); border-color: var(--cobalt-border); }
    .b-neutral { background: var(--surface-muted); color: var(--text-muted); border-color: var(--border); }

    .mono { font-family: var(--mono); font-size: 12px; }
    .code-inline {
      font-family: var(--mono);
      font-size: 12px;
      background: var(--surface-muted);
      border: 1px solid var(--border);
      padding: 1px 5px;
      border-radius: 5px;
      color: var(--text);
    }

    .weight-bar {
      height: 8px;
      border-radius: 999px;
      background: var(--surface-muted);
      border: 1px solid var(--border);
      overflow: hidden;
      margin-top: 8px;
    }
    .weight-fill { height: 100%; background: var(--cobalt); border-radius: 999px; }

    /* Slide 2 interactive architecture flow */
    .arch-flow {
      display: flex;
      align-items: stretch;
      gap: 6px;
      overflow-x: auto;
      padding-bottom: 6px;
      margin-bottom: 14px;
    }
    .arch-node {
      flex: 1 1 140px;
      min-width: 138px;
      border: 1px solid var(--border);
      background: var(--surface);
      border-radius: 9px;
      padding: 11px 11px;
      text-align: left;
      cursor: pointer;
      transition: all 0.12s ease;
    }
    .arch-node:hover { border-color: var(--cobalt); background: var(--bg); }
    .arch-node.selected {
      border-color: var(--cobalt);
      background: var(--cobalt-bg);
      box-shadow: 0 0 0 2px rgba(37, 99, 235, 0.12);
    }
    .arch-node.refuse-node { border-color: var(--rose-border); }
    .arch-step {
      font-size: 10.5px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--text-dim);
      margin-bottom: 4px;
    }
    .arch-name { font-weight: 700; font-size: 13px; color: var(--text); margin-bottom: 3px; }
    .arch-sub { font-size: 11.5px; color: var(--text-muted); }
    .arch-arrow {
      display: flex;
      align-items: center;
      color: var(--text-dim);
      font-weight: 700;
      font-size: 16px;
      flex-shrink: 0;
      user-select: none;
    }

    .inspector-box {
      background: var(--surface);
      border: 1px solid var(--cobalt-border);
      border-radius: var(--radius);
      padding: 16px 18px;
      box-shadow: var(--shadow-sm);
    }

    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12.5px;
    }
    th, td {
      text-align: left;
      padding: 9px 10px;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }
    th {
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--text-dim);
      background: var(--bg);
    }
    .num { text-align: right; font-variant-numeric: tabular-nums; }

    .wall-grid {
      display: grid;
      grid-template-columns: 1fr 48px 1fr;
      gap: 10px;
      align-items: stretch;
      margin-bottom: 14px;
    }
    .wall-divider {
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      border: 1px dashed var(--rose-border);
      background: var(--rose-bg);
      border-radius: 9px;
      color: var(--rose);
      font-size: 11px;
      font-weight: 800;
      text-align: center;
      padding: 8px 4px;
      writing-mode: vertical-rl;
      transform: rotate(180deg);
      letter-spacing: 0.08em;
      text-transform: uppercase;
    }

    .qa-list {
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    details.qa-item {
      border: 1px solid var(--border);
      background: var(--surface);
      border-radius: 9px;
      padding: 11px 14px;
      box-shadow: var(--shadow-sm);
    }
    details.qa-item summary {
      cursor: pointer;
      font-weight: 700;
      font-size: 13.5px;
      color: var(--text);
      list-style: none;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
    }
    details.qa-item summary::after {
      content: "+";
      font-size: 16px;
      color: var(--cobalt);
      font-weight: 700;
    }
    details.qa-item[open] summary::after { content: "−"; }
    details.qa-item p {
      margin: 9px 0 0;
      padding-top: 9px;
      border-top: 1px solid var(--border);
      color: var(--text-secondary);
      font-size: 13px;
    }

    .footer-nav {
      margin-top: 22px;
      padding-top: 14px;
      border-top: 1px solid var(--border);
      display: flex;
      align-items: center;
      justify-content: space-between;
      font-size: 12.5px;
      color: var(--text-dim);
    }

    @media (max-width: 920px) {
      .grid-2, .grid-3, .grid-4, .wall-grid { grid-template-columns: 1fr; }
      .wall-divider { writing-mode: horizontal-tb; transform: none; padding: 8px; }
    }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="top-left">
      <a class="btn" href="/">← Back to Live Workbench</a>
      <span class="title-text">Architecture &amp; Code Walkthrough</span>
    </div>
    <div class="top-right">
      <span id="slideCounter" class="progress-label">Slide 1 / 7</span>
      <button id="prevBtn" class="btn" type="button">← Prev</button>
      <button id="nextBtn" class="btn btn-primary" type="button">Next →</button>
    </div>
  </header>

  <main class="deck-shell">
    <nav class="pill-nav" id="slidePills" aria-label="Walkthrough slides">
      <button class="slide-pill active" data-slide="0" type="button">1. Problem &amp; Thesis</button>
      <button class="slide-pill" data-slide="1" type="button">2. Architecture Flow</button>
      <button class="slide-pill" data-slide="2" type="button">3. Agent Boundaries</button>
      <button class="slide-pill" data-slide="3" type="button">4. Drift &amp; Security</button>
      <button class="slide-pill" data-slide="4" type="button">5. Verifier &amp; Repair</button>
      <button class="slide-pill" data-slide="5" type="button">6. Resume &amp; Revenue</button>
      <button class="slide-pill" data-slide="6" type="button">7. Evidence &amp; Q&amp;A</button>
    </nav>

    <!-- SLIDE 1 -->
    <section class="slide active" data-slide-panel="0">
      <div class="slide-header">
        <div class="slide-kicker">Slide 1 · Core Thesis</div>
        <h1 class="slide-title">The Problem &amp; Core Thesis: Verifiable Revenue Analytics</h1>
        <p class="slide-lead">
          Financial data pipelines break silently when upstream Parquet schemas drift, or hallucinate totals when an LLM touches raw arithmetic.
          <strong>revenue-squad</strong> splits semantic reasoning (<span class="code-inline">gpt-6-luna</span>) from deterministic DuckDB arithmetic and isolated independent verification.
        </p>
      </div>

      <div class="grid-2">
        <div class="card">
          <h3>Why Single-Prompt LLM Analytics Fails <span class="badge b-rose">Failure Modes</span></h3>
          <ul>
            <li><strong>Silent schema drift:</strong> Upstream renames (<span class="code-inline">PULocationID → pu_zone_id</span>) or type changes (<span class="code-inline">1.0</span> float strings) either crash brittle ETL or silently coerce to <span class="code-inline">NULL</span>.</li>
            <li><strong>Self-certification bias:</strong> When the same agent writes SQL and validates its own output, bugs in joins or filters go unnoticed.</li>
            <li><strong>Metric hallucinations:</strong> Passing raw rows into an LLM risks fabricated totals, dropped refunds, or double-counted fare components.</li>
            <li><strong>Prompt injection via data:</strong> Arbitrary strings in Parquet columns must never be interpreted as instructions.</li>
          </ul>
        </div>

        <div class="card">
          <h3>Our Architecture Split <span class="badge b-emerald">Deterministic-First</span></h3>
          <ul>
            <li><strong>LLM only where ambiguity lives:</strong> <span class="code-inline">gpt-6-luna</span> inspects schema/stats tools for unseen column renames, bounded SQL synthesis, and isolated audit sign-off.</li>
            <li><strong>100% deterministic math:</strong> DuckDB executes all aggregations directly over Parquet views (<span class="code-inline">SUM(total_amount)</span>) — zero arithmetic in Python or LLM tokens.</li>
            <li><strong>Hard-coded safety gates:</strong> Verification is isolated from builder views/SQL and can never be overridden by LLM commentary.</li>
            <li><strong>Fail-closed refusal (exit <span class="code-inline">2</span>):</strong> Missing columns, <span class="code-inline">NaN</span>/<span class="code-inline">Inf</span>, or failed reconciliation suppress CSV emission completely.</li>
          </ul>
        </div>
      </div>

      <div class="grid-4">
        <div class="card">
          <h3>Agent Design <span class="badge b-cobalt">30%</span></h3>
          <p>Four cleanly scoped roles (<span class="code-inline">Profiler</span>, <span class="code-inline">DriftAnalyst</span>, <span class="code-inline">QueryBuilder</span>, <span class="code-inline">IndependentVerifier</span>) with explicit state &amp; budget bounds.</p>
          <div class="weight-bar"><div class="weight-fill" style="width:30%;"></div></div>
        </div>
        <div class="card">
          <h3>Drift Handling <span class="badge b-cobalt">25%</span></h3>
          <p>Deterministic contract fast-path + bounded <span class="code-inline">gpt-6-luna</span> tool loop + post-LLM sanity &amp; cast guards.</p>
          <div class="weight-bar"><div class="weight-fill" style="width:25%;"></div></div>
        </div>
        <div class="card">
          <h3>Verification <span class="badge b-cobalt">25%</span></h3>
          <p>Strict information wall, 12 independent DuckDB checks, raw source reconciliation without joins, bounded repair loop.</p>
          <div class="weight-bar"><div class="weight-fill" style="width:25%;"></div></div>
        </div>
        <div class="card">
          <h3>Judgement <span class="badge b-cobalt">20%</span></h3>
          <p>Refusal discipline, durable SQLite WAL resume invalidation, cost/step caps, and honest architectural tradeoffs.</p>
          <div class="weight-bar"><div class="weight-fill" style="width:20%;"></div></div>
        </div>
      </div>
    </section>

    <!-- SLIDE 2 -->
    <section class="slide" data-slide-panel="1">
      <div class="slide-header">
        <div class="slide-kicker">Slide 2 · End-to-End Execution</div>
        <h1 class="slide-title">End-to-End Architecture Flow</h1>
        <p class="slide-lead">
          Every run moves through deterministic DuckDB streaming views, SHA-256 fingerprinting, and four isolated agent stages.
          <strong>Click any node below</strong> to inspect its file path, inputs, outputs, and failure modes.
        </p>
      </div>

      <div class="arch-flow" id="archFlow">
        <button class="arch-node selected" data-node="cli" type="button">
          <div class="arch-step">Entry</div>
          <div class="arch-name">CLI + .env</div>
          <div class="arch-sub">Args, BudgetConfig, RunStore</div>
        </button>
        <div class="arch-arrow">→</div>
        <button class="arch-node" data-node="duckdb" type="button">
          <div class="arch-step">Ingest</div>
          <div class="arch-name">DuckDB VIEW + SHA-256</div>
          <div class="arch-sub">Streaming Parquet, fingerprints</div>
        </button>
        <div class="arch-arrow">→</div>
        <button class="arch-node" data-node="profiler" type="button">
          <div class="arch-step">Stage 1</div>
          <div class="arch-name">ProfilerAgent</div>
          <div class="arch-sub">Single-pass stats scan</div>
        </button>
        <div class="arch-arrow">→</div>
        <button class="arch-node" data-node="drift" type="button">
          <div class="arch-step">Stage 2</div>
          <div class="arch-name">DriftAnalystAgent</div>
          <div class="arch-sub">Rules + gpt-6-luna tools</div>
        </button>
        <div class="arch-arrow">→</div>
        <button class="arch-node" data-node="builder" type="button">
          <div class="arch-step">Stage 3</div>
          <div class="arch-name">QueryBuilderAgent</div>
          <div class="arch-sub">Canonical views + SQL + Repair</div>
        </button>
        <div class="arch-arrow">→</div>
        <button class="arch-node" data-node="verifier" type="button">
          <div class="arch-step">Stage 4</div>
          <div class="arch-name">IndependentVerifier</div>
          <div class="arch-sub">12 isolated checks + Audit</div>
        </button>
        <div class="arch-arrow">→</div>
        <button class="arch-node refuse-node" data-node="publish" type="button">
          <div class="arch-step">Outcome</div>
          <div class="arch-name">Publish / REFUSED</div>
          <div class="arch-sub">Artifacts or Exit 2</div>
        </button>
      </div>

      <div class="inspector-box" id="archInspector"></div>
    </section>

    <!-- SLIDE 3 -->
    <section class="slide" data-slide-panel="2">
      <div class="slide-header">
        <div class="slide-kicker">Slide 3 · Separation of Concerns</div>
        <h1 class="slide-title">Agent Boundaries &amp; File Map</h1>
        <p class="slide-lead">
          Why 4 bounded agents earn their complexity over a single monolithic prompt: each module has a single responsibility, narrow interface, and independent failure boundary.
        </p>
      </div>

      <div class="grid-3">
        <div class="card">
          <h3>ProfilerAgent <span class="badge b-neutral mono">agents/profiler.py</span></h3>
          <p>Single-pass DuckDB scan over <span class="code-inline">raw_trips</span> — avoids N+1 full-table passes on 3.4M+ row Parquet files.</p>
          <ul>
            <li>Outputs <span class="code-inline">DatasetProfile</span>: row count, types, null rates, <span class="code-inline">APPROX_COUNT_DISTINCT</span>, min/max, <span class="code-inline">NaN</span>/<span class="code-inline">Inf</span>, out-of-month count.</li>
            <li>No LLM calls; pure observation.</li>
          </ul>
        </div>
        <div class="card">
          <h3>DriftAnalystAgent <span class="badge b-cobalt mono">agents/drift.py</span></h3>
          <p>Compares profile against <span class="code-inline">revenue_contract.yaml</span>.</p>
          <ul>
            <li>Fast-path: exact/alias match → <span class="code-inline">COMPATIBLE</span> (0 LLM calls).</li>
            <li>Unseen drift: bounded <span class="code-inline">gpt-6-luna</span> tool loop + <span class="code-inline">_validate_llm_decision</span> + <span class="code-inline">_check_cast_sanity</span>.</li>
          </ul>
        </div>
        <div class="card">
          <h3>QueryBuilderAgent <span class="badge b-cobalt mono">agents/query_builder.py</span></h3>
          <p>Builds <span class="code-inline">canonical_trips</span> → <span class="code-inline">normalized_trips</span> → <span class="code-inline">reportable_trips</span> and generates aggregation SQL.</p>
          <ul>
            <li>SQL passes <span class="code-inline">validate_safe_select_sql</span> before execution.</li>
            <li>Repair loop adjusts projections/rounding only from verifier errors.</li>
          </ul>
        </div>
      </div>

      <div class="grid-2">
        <div class="card">
          <h3>IndependentVerifierAgent <span class="badge b-emerald mono">agents/verifier.py</span></h3>
          <p>Completely isolated from builder SQL, views, and prompts.</p>
          <ul>
            <li>Independently runs <span class="code-inline">DESCRIBE raw_trips</span>, builds <span class="code-inline">verifier_*</span> views, and executes 12 hard checks.</li>
            <li>Optional <span class="code-inline">_run_isolated_llm_audit</span> produces a 2-sentence finance sign-off that <strong>cannot flip</strong> <span class="code-inline">REJECTED</span> to <span class="code-inline">ACCEPTED</span>.</li>
          </ul>
        </div>
        <div class="card">
          <h3>Control Plane &amp; Durability <span class="badge b-neutral">Core Modules</span></h3>
          <ul>
            <li><span class="code-inline">orchestrator.py</span>: deterministic state machine, fingerprint checks, bounded repair loop, and fail-closed <span class="code-inline">_refuse()</span>.</li>
            <li><span class="code-inline">llm.py</span>: <span class="code-inline">BudgetTracker</span> (<span class="code-inline">max_steps=25</span>, <span class="code-inline">max_cost_usd=$0.50</span>, <span class="code-inline">gpt-6-luna</span> pricing) + <span class="code-inline">OpenAIJsonClient</span>.</li>
            <li><span class="code-inline">persistence.py</span>: SQLite WAL <span class="code-inline">RunStore</span> with atomic <span class="code-inline">artifacts</span> and append-only <span class="code-inline">events</span>.</li>
          </ul>
        </div>
      </div>
    </section>

    <!-- SLIDE 4 -->
    <section class="slide" data-slide-panel="3">
      <div class="slide-header">
        <div class="slide-kicker">Slide 4 · Schema Drift &amp; Security</div>
        <h1 class="slide-title">Drift Handling Matrix &amp; Security Firewall</h1>
        <p class="slide-lead">
          Real TLC datasets evolve across years, and unseen vendor schemas require semantic judgment without trusting raw row values or allowing arbitrary SQL.
        </p>
      </div>

      <div class="card" style="margin-bottom:14px;">
        <h3>Drift Decision Matrix <span class="badge b-cobalt">revenue_contract.yaml</span></h3>
        <table>
          <thead>
            <tr>
              <th>Status</th>
              <th>Trigger</th>
              <th>Mechanism</th>
              <th>Pipeline Action</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td><span class="badge b-emerald">COMPATIBLE</span></td>
              <td>All 3 required fields match contract aliases uniquely with valid types &amp; <span class="code-inline">row_count &gt; 0</span></td>
              <td>Deterministic allow-list</td>
              <td>Proceed immediately (0 LLM drift calls)</td>
            </tr>
            <tr>
              <td><span class="badge b-amber">ADAPTED</span></td>
              <td>Unseen column renames (e.g. <span class="code-inline">pu_zone_id</span>, <span class="code-inline">pay_method</span>, <span class="code-inline">trip_total_usd</span>)</td>
              <td><span class="code-inline">gpt-6-luna</span> tools + post-LLM guards</td>
              <td>Record mapping &amp; float-int normalization; proceed</td>
            </tr>
            <tr>
              <td><span class="badge b-cobalt">AMBIGUOUS</span></td>
              <td>Multiple columns match a required field or evidence cannot disambiguate</td>
              <td>Rule conflict or LLM ambiguity</td>
              <td><strong>Refuse (exit 2)</strong>; escalate for contract update</td>
            </tr>
            <tr>
              <td><span class="badge b-rose">BREAKING</span></td>
              <td>Missing required column (e.g. <span class="code-inline">trip_distance</span> ≠ <span class="code-inline">total_amount</span>), bad type, or empty file</td>
              <td>Rule rejection or LLM + cast check</td>
              <td><strong>Refuse (exit 2)</strong>; suppress CSV emission</td>
            </tr>
          </tbody>
        </table>
      </div>

      <div class="grid-3">
        <div class="card">
          <h3>Real 2024-01 → 2025-01 Drift <span class="badge b-emerald">Observed</span></h3>
          <ul>
            <li><strong>Additive column:</strong> 2025-01 added <span class="code-inline">cbd_congestion_fee</span> (19 → 20 columns). Logged as harmless additive drift and ignored since <span class="code-inline">total_amount</span> already includes it.</li>
            <li><strong>Payment mix shift:</strong> Code <span class="code-inline">0</span> (<span class="code-inline">Flex Fare trip</span>) surged from <strong>140,162</strong> trips in 2024-01 to <strong>540,149</strong> trips in 2025-01.</li>
          </ul>
        </div>
        <div class="card">
          <h3>Prompt Injection Defense <span class="badge b-amber">[UNTRUSTED_DATA]</span></h3>
          <ul>
            <li><span class="code-inline">DriftAnalystAgent</span> exposes only 2 read-only tools: <span class="code-inline">describe_raw_trips()</span> and <span class="code-inline">inspect_column_stats(column_name)</span>.</li>
            <li>Sample values are wrapped with <span class="code-inline">[UNTRUSTED_DATA]</span> prefixes &amp; length-capped, and post-LLM <span class="code-inline">_validate_llm_decision</span> + <span class="code-inline">_check_cast_sanity</span> verify every claim against DuckDB.</li>
          </ul>
        </div>
        <div class="card">
          <h3>SQL Keyword Firewall <span class="badge b-rose">validate_safe_select_sql</span></h3>
          <ul>
            <li>Enforces single <span class="code-inline">SELECT</span> or <span class="code-inline">WITH</span> statement only.</li>
            <li>Blocks multi-statement <span class="code-inline">;</span> injection and forbidden keywords (<span class="code-inline">INSERT</span>, <span class="code-inline">UPDATE</span>, <span class="code-inline">DELETE</span>, <span class="code-inline">DROP</span>, <span class="code-inline">CREATE</span>, <span class="code-inline">COPY</span>, <span class="code-inline">ATTACH</span>, <span class="code-inline">PRAGMA</span>).</li>
            <li>Restricts query target to <span class="code-inline">reportable_trips</span>.</li>
          </ul>
        </div>
      </div>
    </section>

    <!-- SLIDE 5 -->
    <section class="slide" data-slide-panel="4">
      <div class="slide-header">
        <div class="slide-kicker">Slide 5 · Audit Independence</div>
        <h1 class="slide-title">Verification Independence &amp; Bounded Repair Loop</h1>
        <p class="slide-lead">
          An agent never grades its own homework. <span class="code-inline">IndependentVerifierAgent</span> operates behind an information wall and gates all outputs with 12 deterministic checks.
        </p>
      </div>

      <div class="wall-grid">
        <div class="card">
          <h3>What the Verifier Sees <span class="badge b-emerald">Allowed Inputs</span></h3>
          <ul>
            <li>Raw DuckDB <span class="code-inline">raw_trips</span> view &amp; optional <span class="code-inline">zone_lookup</span> table.</li>
            <li>Authoritative <span class="code-inline">revenue_contract.yaml</span> + target <span class="code-inline">month</span>.</li>
            <li>Builder's final <span class="code-inline">output_rows</span> list (to compare against).</li>
            <li><span class="code-inline">adapted_mapping</span> <em>only</em> as fallback when a column isn't in contract allow-lists.</li>
          </ul>
        </div>
        <div class="wall-divider">Information Wall</div>
        <div class="card">
          <h3>Strictly Blocked from Verifier <span class="badge b-rose">Zero Access</span></h3>
          <ul>
            <li>QueryBuilder's <span class="code-inline">canonical_trips</span>, <span class="code-inline">normalized_trips</span>, or <span class="code-inline">reportable_trips</span> views.</li>
            <li>QueryBuilder's generated SQL string or dry-run tool outputs.</li>
            <li>Profiler / Drift / Builder LLM conversation histories and reasoning traces.</li>
            <li>Tests even poison <span class="code-inline">reportable_trips</span> with fake <span class="code-inline">999.0</span> data to prove verifier isolation!</li>
          </ul>
        </div>
      </div>

      <div class="grid-2">
        <div class="card">
          <h3>All 12 Independent Hard Checks <span class="badge b-emerald">Deterministic Gate</span></h3>
          <ul>
            <li><span class="code-inline">independent_mapping</span> — independent resolution matches contract / adapted fallback.</li>
            <li><span class="code-inline">no_null_revenue</span> &amp; <span class="code-inline">no_nonfinite_revenue</span> — zero NULL or <span class="code-inline">NaN</span>/<span class="code-inline">Inf</span> charges.</li>
            <li><span class="code-inline">valid_numeric_coercions</span> — zero non-null values lost by <span class="code-inline">TRY_CAST</span>.</li>
            <li><span class="code-inline">unique_group_keys</span> — exact schema &amp; no duplicate <span class="code-inline">(borough, zone, payment)</span> keys.</li>
            <li><span class="code-inline">group_by_group_reconciliation</span> — every group's revenue &amp; trip count matches <span class="code-inline">verifier_trips</span>.</li>
            <li><span class="code-inline">raw_source_reconciliation</span> — reconciles directly to <span class="code-inline">raw_trips</span> <span class="code-inline">COUNT(*)</span> &amp; <span class="code-inline">SUM</span> <strong>without zone join</strong>.</li>
            <li><span class="code-inline">revenue_reconciliation</span> &amp; <span class="code-inline">row_count_reconciliation</span> &amp; <span class="code-inline">finite_revenue</span>.</li>
            <li><span class="code-inline">month_consistency</span> (≤5% out-of-month tolerance) &amp; <span class="code-inline">negative_and_zero_values_reported</span>.</li>
          </ul>
        </div>

        <div class="card">
          <h3>Bounded Repair Loop &amp; Isolated Audit <span class="badge b-amber">BudgetTracker</span></h3>
          <ul>
            <li><strong>Max repairs = 2:</strong> On <span class="code-inline">REJECTED</span> or SQL error, structured <span class="code-inline">verification.errors</span> feed into <span class="code-inline">QueryBuilderAgent.repair()</span> (e.g., enabling float-int normalization or unrounded sums).</li>
            <li><strong>Hard cost &amp; step caps:</strong> <span class="code-inline">BudgetTracker</span> aborts via <span class="code-inline">BudgetExceededError</span> if <span class="code-inline">steps_used &gt; 25</span> or <span class="code-inline">estimated_cost_usd &gt; $0.50</span>.</li>
            <li><strong>Isolated <span class="code-inline">audit_summary</span>:</strong> <span class="code-inline">gpt-6-luna</span> receives only summary check results &amp; metrics (no raw data) to write a 2-sentence finance sign-off; hard <span class="code-inline">REJECTED</span> can never be flipped to <span class="code-inline">ACCEPTED</span>.</li>
          </ul>
        </div>
      </div>
    </section>

    <!-- SLIDE 6 -->
    <section class="slide" data-slide-panel="5">
      <div class="slide-header">
        <div class="slide-kicker">Slide 6 · Durability &amp; Financial Judgement</div>
        <h1 class="slide-title">Durable State (<span class="code-inline">--resume</span>), Revenue Defense &amp; Honest Limitations</h1>
        <p class="slide-lead">
          Resume safety relies on cryptographic input fingerprints so stale artifacts are never reused across months, files, or contract edits.
        </p>
      </div>

      <div class="grid-2">
        <div class="card">
          <h3>SQLite WAL &amp; Fingerprint Invalidation <span class="badge b-cobalt">--resume</span></h3>
          <ul>
            <li><strong>SQLite settings:</strong> <span class="code-inline">PRAGMA journal_mode=WAL</span> + <span class="code-inline">PRAGMA synchronous=FULL</span> across <span class="code-inline">runs</span>, <span class="code-inline">artifacts</span>, and append-only <span class="code-inline">events</span>.</li>
            <li><strong>Composite pipeline fingerprint:</strong> <span class="code-inline">pipeline_fp = sha256(month | source_fp | zone_fp | contract_fp)</span>.</li>
            <li><strong>Granular reuse:</strong>
              <ul>
                <li><span class="code-inline">profile</span> reused only if <span class="code-inline">source_fp</span> AND <span class="code-inline">month</span> match.</li>
                <li><span class="code-inline">drift</span> reused only if <span class="code-inline">month</span>, <span class="code-inline">source_fp</span>, AND <span class="code-inline">contract_fp</span> match.</li>
                <li><span class="code-inline">final_report</span> / <span class="code-inline">query_output</span> reused only if full <span class="code-inline">pipeline_fp</span> matches.</li>
              </ul>
            </li>
            <li>If you re-run with a new month or modified zone CSV on the same <span class="code-inline">--run-id</span>, stale stages invalidate automatically.</li>
          </ul>
        </div>

        <div class="card">
          <h3>Defending <span class="code-inline">SUM(total_amount)</span> <span class="badge b-emerald">Contract Policy</span></h3>
          <ul>
            <li><strong>Authoritative gross trip charges:</strong> Using <span class="code-inline">total_amount</span> avoids double-counting <span class="code-inline">fare_amount + extra + tip_amount + tolls_amount + congestion_surcharge + cbd_congestion_fee</span>.</li>
            <li><strong>Negative &amp; zero fares retained:</strong> Refunds, disputes, and adjustments remain in <span class="code-inline">SUM(total_amount)</span> and are explicitly counted in <span class="code-inline">negative_rows</span> and <span class="code-inline">zero_rows</span>.</li>
            <li><strong>Null / <span class="code-inline">NaN</span> / <span class="code-inline">Inf</span> refused:</strong> Financial totals are never silently dropped or zero-filled.</li>
            <li><strong>Clock-skew tolerance:</strong> Up to 5% out-of-month rows (e.g., 22 of 3.47M in 2025-01) pass and are surfaced; &gt;5% triggers refusal.</li>
          </ul>
        </div>
      </div>

      <div class="card">
        <h3>Honest Limitations &amp; Operational Tradeoffs <span class="badge b-neutral">Judgement</span></h3>
        <div class="grid-2" style="margin-bottom:0;">
          <ul style="margin-top:0;">
            <li><strong>Upstream semantics:</strong> Verifies schema integrity and mathematical reconciliation against the Parquet file — not whether TLC's taximeter recorded a trip accurately or emitted duplicate trip IDs.</li>
            <li><strong>Zone lookup dependency:</strong> If <span class="code-inline">taxi_zone_lookup.csv</span> is absent, falls back cleanly to numeric IDs labeled <span class="code-inline">Zone lookup unavailable</span> while still reconciling raw totals.</li>
          </ul>
          <ul style="margin-top:0;">
            <li><strong>Approximate profile cardinality:</strong> <span class="code-inline">ProfilerAgent</span> uses <span class="code-inline">APPROX_COUNT_DISTINCT</span> for fast single-pass scanning; exact counts come from verification.</li>
            <li><strong>Single-node scope:</strong> DuckDB + SQLite targets monthly batch analytics rather than distributed multi-tenant streaming.</li>
          </ul>
        </div>
      </div>
    </section>

    <!-- SLIDE 7 -->
    <section class="slide" data-slide-panel="6">
      <div class="slide-header">
        <div class="slide-kicker">Slide 7 · Verified Results &amp; Interview Prep</div>
        <h1 class="slide-title">Live Evidence Summary &amp; Tough Walkthrough Q&amp;A</h1>
        <p class="slide-lead">
          All evidence bundles in <span class="code-inline">evidence/</span> were generated live with <span class="code-inline">gpt-6-luna</span> (<span class="code-inline">$0.10/1M</span> input, <span class="code-inline">$0.50/1M</span> output) and backed by 34 automated tests.
        </p>
      </div>

      <div class="card" style="margin-bottom:16px;">
        <h3>Verified Submission Evidence <span class="badge b-emerald">34 / 34 Tests Passing · Ruff Clean</span></h3>
        <div style="overflow-x:auto;">
          <table>
            <thead>
              <tr>
                <th>Run / Bundle</th>
                <th>Status</th>
                <th>Drift</th>
                <th class="num">Source Rows</th>
                <th class="num">Output Groups</th>
                <th class="num">Total Revenue (USD)</th>
                <th class="num">LLM Cost / Notes</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td class="mono">evidence/2024-01</td>
                <td><span class="badge b-emerald">ACCEPTED</span></td>
                <td><span class="badge b-emerald">COMPATIBLE</span></td>
                <td class="num mono">2,964,624</td>
                <td class="num mono">1,102</td>
                <td class="num mono"><strong>$79,456,384.28</strong></td>
                <td class="num mono">$0.0004307 (4 calls, 12/12)</td>
              </tr>
              <tr>
                <td class="mono">evidence/2025-01</td>
                <td><span class="badge b-emerald">ACCEPTED</span></td>
                <td><span class="badge b-emerald">COMPATIBLE</span></td>
                <td class="num mono">3,475,226</td>
                <td class="num mono">1,150</td>
                <td class="num mono"><strong>$89,005,026.80</strong></td>
                <td class="num mono">$0.0004441 (4 calls, 22 OOM)</td>
              </tr>
              <tr>
                <td class="mono">evidence/drift_handled</td>
                <td><span class="badge b-emerald">ACCEPTED</span></td>
                <td><span class="badge b-amber">ADAPTED</span></td>
                <td class="num mono">6</td>
                <td class="num mono">6</td>
                <td class="num mono"><strong>$100.50</strong></td>
                <td class="num mono">$0.0008942 (7 calls, LLM tools)</td>
              </tr>
              <tr>
                <td class="mono">evidence/refusal</td>
                <td><span class="badge b-rose">REFUSED</span></td>
                <td><span class="badge b-rose">BREAKING</span></td>
                <td class="num mono">2</td>
                <td class="num mono">0</td>
                <td class="num mono">— (No CSV)</td>
                <td class="num mono">Exit code 2 ($0.0004344)</td>
              </tr>
              <tr>
                <td class="mono">--resume (2025-01)</td>
                <td><span class="badge b-emerald">ACCEPTED</span></td>
                <td><span class="badge b-cobalt">CACHED</span></td>
                <td class="num mono">3,475,226</td>
                <td class="num mono">1,150</td>
                <td class="num mono">$89,005,026.80</td>
                <td class="num mono">0.204s · 0 extra LLM calls</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="grid-2" style="align-items:start;">
        <div>
          <h3 style="margin:0 0 10px;font-size:14px;">Top 8 Walkthrough Questions &amp; Crisp Answers</h3>
          <div class="qa-list">
            <details class="qa-item" open>
              <summary>1. Why 4 agents instead of 1 smart prompt with DuckDB tools?</summary>
              <p>A single agent with DuckDB access can self-certify broken SQL or ignore silent coercion drops. Splitting observation (<span class="code-inline">Profiler</span>), schema judgement (<span class="code-inline">DriftAnalyst</span>), SQL synthesis (<span class="code-inline">QueryBuilder</span>), and independent recomputation (<span class="code-inline">IndependentVerifier</span>) guarantees no single prompt can alter arithmetic and pass its own audit.</p>
            </details>
            <details class="qa-item">
              <summary>2. What if the LLM hallucinates a column mapping during unseen drift?</summary>
              <p>First, the LLM never sees raw rows — only schema + sanitized <span class="code-inline">[UNTRUSTED_DATA]</span> stats. Second, <span class="code-inline">_validate_llm_decision()</span> rejects duplicate targets, missing columns, disallowed types, or semantically banned pairs like <span class="code-inline">trip_distance → total_amount</span>. Third, <span class="code-inline">_check_cast_sanity()</span> tests DuckDB <span class="code-inline">TRY_CAST</span> loss before accepting <span class="code-inline">ADAPTED</span>.</p>
            </details>
            <details class="qa-item">
              <summary>3. How do you prove IndependentVerifierAgent is truly isolated?</summary>
              <p><span class="code-inline">verifier.py</span> never reads <span class="code-inline">canonical_trips</span>, <span class="code-inline">reportable_trips</span>, or builder SQL. It runs its own <span class="code-inline">DESCRIBE raw_trips</span>, constructs <span class="code-inline">verifier_canonical</span> → <span class="code-inline">verifier_trips</span>, and checks <span class="code-inline">raw_source_reconciliation</span> directly against <span class="code-inline">raw_trips</span> without joins. In <span class="code-inline">tests/test_resilience.py</span>, we explicitly poison <span class="code-inline">reportable_trips</span> with <span class="code-inline">999.0</span> and verify the verifier is unaffected.</p>
            </details>
            <details class="qa-item">
              <summary>4. What happens if a taxi zone lookup join duplicates or drops rows?</summary>
              <p><span class="code-inline">raw_source_reconciliation</span> compares grouped <span class="code-inline">SUM(revenue_usd)</span> and <span class="code-inline">SUM(trip_count)</span> directly to <span class="code-inline">raw_trips</span> <em>without any zone join</em>. Any fan-out join or dropped row fails both <span class="code-inline">row_count_reconciliation</span> and <span class="code-inline">raw_source_reconciliation</span> immediately.</p>
            </details>
            <details class="qa-item">
              <summary>5. Can the Verifier's LLM audit flip a failed run to ACCEPTED?</summary>
              <p>No. <span class="code-inline">hard_status</span> is computed strictly from deterministic <span class="code-inline">errors</span> before <span class="code-inline">_run_isolated_llm_audit()</span> runs, and <span class="code-inline">VerificationResult(status=hard_status)</span> ignores the LLM's verdict field if it ever disagreed.</p>
            </details>
            <details class="qa-item">
              <summary>6. Why retain negative and zero total_amount rows instead of filtering them?</summary>
              <p>NYC TLC data includes legitimate refunds, voided charges, and zero-fare trips. Filtering them would cause <span class="code-inline">SUM(total_amount)</span> to diverge from gross passenger trip charges. Our contract retains them and surfaces exact <span class="code-inline">negative_rows</span> and <span class="code-inline">zero_rows</span> counts in verification metrics, while strictly refusing <span class="code-inline">NULL</span> or <span class="code-inline">NaN</span>/<span class="code-inline">Inf</span>.</p>
            </details>
            <details class="qa-item">
              <summary>7. How does --resume avoid stale caches if inputs change?</summary>
              <p>Every stage checks cryptographic SHA-256 fingerprints: <span class="code-inline">profile</span> checks <span class="code-inline">(source_fp, month)</span>, <span class="code-inline">drift</span> checks <span class="code-inline">(month, source_fp, contract_fp)</span>, and <span class="code-inline">query_output</span> / <span class="code-inline">final_report</span> check <span class="code-inline">pipeline_fp = sha256(month | source_fp | zone_fp | contract_fp)</span>. Changing the month or zone CSV on the same <span class="code-inline">--run-id</span> invalidates downstream stages automatically.</p>
            </details>
            <details class="qa-item">
              <summary>8. How do you prevent infinite repair loops or runaway OpenAI spend?</summary>
              <p><span class="code-inline">max_repairs</span> is clamped to <span class="code-inline">0..2</span>, LLM tool loops have hard <span class="code-inline">max_turns</span> caps, and <span class="code-inline">BudgetTracker</span> tracks every step and token cost (<span class="code-inline">max_steps=25</span>, <span class="code-inline">max_cost_usd=$0.50</span>), raising <span class="code-inline">BudgetExceededError</span> which transitions cleanly into <span class="code-inline">_refuse()</span>.</p>
            </details>
          </div>
        </div>

        <div class="card">
          <h3>Submission Readiness Checklist <span class="badge b-emerald">Verified</span></h3>
          <ul>
            <li><span class="badge b-emerald">✓</span> Primary CLI <span class="code-inline">revenue-squad run --month YYYY-MM</span> works end-to-end (real TLC 2024-01 &amp; 2025-01).</li>
            <li><span class="badge b-emerald">✓</span> Live OpenAI <span class="code-inline">gpt-6-luna</span> evidence committed in <span class="code-inline">evidence/</span> (no binary Parquet/SQLite in git).</li>
            <li><span class="badge b-emerald">✓</span> Refusal path returns exit code <span class="code-inline">2</span> and suppresses CSV output.</li>
            <li><span class="badge b-emerald">✓</span> Security firewall tested (<span class="code-inline">tests/test_security.py</span>) against SQL injection &amp; untrusted data.</li>
            <li><span class="badge b-emerald">✓</span> Zero secrets in repo (<span class="code-inline">.env</span> gitignored, <span class="code-inline">.env.example</span> uses placeholder).</li>
            <li><span class="badge b-emerald">✓</span> <span class="code-inline">.venv/bin/ruff check .</span> &amp; <span class="code-inline">.venv/bin/pytest -v</span> (34/34) green.</li>
          </ul>
          <div style="margin-top:12px;">
            <a class="btn btn-primary" href="/">Open Live Workbench →</a>
          </div>
        </div>
      </div>
    </section>

    <div class="footer-nav">
      <span>Keyboard shortcuts: <span class="code-inline">←</span> Previous slide · <span class="code-inline">→</span> Next slide</span>
      <span class="mono">revenue-squad · verifiable-revenue-squad</span>
    </div>
  </main>

  <script>
    const ARCH_DETAILS = {
      cli: {
        title: 'CLI & Configuration Entry',
        file: 'revenue_squad/cli.py · revenue_squad/models.py',
        inputs: 'CLI flags (--month, --parquet, --zone-lookup, --resume, --max-repairs, --model) + .env defaults (gpt-6-luna)',
        outputs: 'BudgetConfig(max_steps=25, max_cost_usd=0.50, model="gpt-6-luna") passed to SquadOrchestrator',
        failures: 'Missing/unparseable YYYY-MM month or missing local Parquet file returns exit code 1 before pipeline start.'
      },
      duckdb: {
        title: 'DuckDB Streaming VIEW + SHA-256 Fingerprints',
        file: 'revenue_squad/db.py · revenue_squad/fingerprint.py',
        inputs: 'Local Parquet file path + optional taxi_zone_lookup.csv',
        outputs: 'Read-only DuckDB VIEW raw_trips + zone_lookup table + source_fp, zone_fp, contract_fp, pipeline_fp',
        failures: 'Streams Parquet lazily in DuckDB without loading 3.4M rows into Python RAM; SHA-256 detects any byte change.'
      },
      profiler: {
        title: 'Stage 1: ProfilerAgent',
        file: 'revenue_squad/agents/profiler.py',
        inputs: 'DuckDB raw_trips view, source_fingerprint, target month',
        outputs: 'DatasetProfile (row_count, column types, null %, APPROX_COUNT_DISTINCT, NaN/Inf, out_of_month_rows)',
        failures: 'Single-pass SQL prevents N+1 scans. Warnings & stats are factual metadata only; zero raw values enter prompts.'
      },
      drift: {
        title: 'Stage 2: DriftAnalystAgent',
        file: 'revenue_squad/agents/drift.py · revenue_squad/contracts/revenue_contract.yaml',
        inputs: 'DatasetProfile + versioned YAML contract + optional OpenAIJsonClient',
        outputs: 'DriftDecision (COMPATIBLE | ADAPTED | AMBIGUOUS | BREAKING, mapping, reasons, tool_calls)',
        failures: 'AMBIGUOUS or BREAKING drift, duplicate mappings, disallowed column types, or failed cast sanity triggers _refuse() (exit 2).'
      },
      builder: {
        title: 'Stage 3: QueryBuilderAgent (+ Bounded Repair Loop)',
        file: 'revenue_squad/agents/query_builder.py',
        inputs: 'Drift mapping, has_zones, contract, optional verifier feedback on repair',
        outputs: 'canonical_trips -> normalized_trips -> reportable_trips views, safe SELECT SQL, grouped rows',
        failures: 'SQL blocked by validate_safe_select_sql or DuckDB execution error triggers bounded repair (max 2) or _refuse().'
      },
      verifier: {
        title: 'Stage 4: IndependentVerifierAgent',
        file: 'revenue_squad/agents/verifier.py',
        inputs: 'ONLY raw_trips, zone_lookup, contract, output_rows (+ adapted_mapping fallback for unseen columns)',
        outputs: 'VerificationResult (ACCEPTED | REJECTED, 12 hard checks, metrics, isolated audit_summary)',
        failures: 'Any failed check (null/NaN, bad coercion, group mismatch, >5% out-of-month, join fan-out) rejects output.'
      },
      publish: {
        title: 'Publish Bundle or Fail-Closed Refusal',
        file: 'revenue_squad/orchestrator.py · revenue_squad/persistence.py',
        inputs: 'VerificationResult + RunStore (SQLite WAL, synchronous=FULL)',
        outputs: 'ACCEPTED (exit 0): report.json + revenue_by_zone_payment.csv + trace.json | REFUSED (exit 2): report.json + trace.json (CSV deleted)',
        failures: 'Never emits partial or unverified CSVs on refusal; durable state enables safe --resume.'
      }
    };

    let currentSlide = 0;
    const totalSlides = 7;

    function showSlide(idx) {
      currentSlide = Math.max(0, Math.min(totalSlides - 1, idx));
      document.querySelectorAll('.slide').forEach(el => {
        el.classList.toggle('active', Number(el.getAttribute('data-slide-panel')) === currentSlide);
      });
      document.querySelectorAll('.slide-pill').forEach(el => {
        el.classList.toggle('active', Number(el.getAttribute('data-slide')) === currentSlide);
      });
      document.getElementById('slideCounter').textContent = `Slide ${currentSlide + 1} / ${totalSlides}`;
      document.getElementById('prevBtn').disabled = currentSlide === 0;
      document.getElementById('nextBtn').disabled = currentSlide === totalSlides - 1;
    }

    function selectArchNode(key) {
      const info = ARCH_DETAILS[key];
      if (!info) return;
      document.querySelectorAll('.arch-node').forEach(n => {
        n.classList.toggle('selected', n.getAttribute('data-node') === key);
      });
      document.getElementById('archInspector').innerHTML = `
        <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:10px;">
          <strong style="font-size:15px;">${info.title}</strong>
          <span class="badge b-cobalt mono">${info.file}</span>
        </div>
        <div class="grid-3" style="margin-bottom:0;">
          <div>
            <div style="font-size:11px;font-weight:700;text-transform:uppercase;color:var(--text-dim);margin-bottom:3px;">Inputs</div>
            <div style="font-size:13px;color:var(--text-secondary);">${info.inputs}</div>
          </div>
          <div>
            <div style="font-size:11px;font-weight:700;text-transform:uppercase;color:var(--text-dim);margin-bottom:3px;">Outputs</div>
            <div style="font-size:13px;color:var(--text-secondary);">${info.outputs}</div>
          </div>
          <div>
            <div style="font-size:11px;font-weight:700;text-transform:uppercase;color:var(--text-dim);margin-bottom:3px;">Failure Modes &amp; Guards</div>
            <div style="font-size:13px;color:var(--text-secondary);">${info.failures}</div>
          </div>
        </div>
      `;
    }

    document.querySelectorAll('.slide-pill').forEach(btn => {
      btn.addEventListener('click', () => showSlide(Number(btn.getAttribute('data-slide'))));
    });
    document.getElementById('prevBtn').addEventListener('click', () => showSlide(currentSlide - 1));
    document.getElementById('nextBtn').addEventListener('click', () => showSlide(currentSlide + 1));

    document.querySelectorAll('.arch-node').forEach(node => {
      node.addEventListener('click', () => selectArchNode(node.getAttribute('data-node')));
    });

    document.addEventListener('keydown', (e) => {
      const tag = (e.target && e.target.tagName) ? e.target.tagName.toUpperCase() : '';
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      if (e.key === 'ArrowRight') showSlide(currentSlide + 1);
      if (e.key === 'ArrowLeft') showSlide(currentSlide - 1);
    });

    selectArchNode('cli');
    showSlide(0);
  </script>
</body>
</html>
"""
