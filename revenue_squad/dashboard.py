from __future__ import annotations

import csv
import json
import sqlite3
import threading
import urllib.parse
import webbrowser
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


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
    if not run_id or run_id in {".", ".."}:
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


def _build_bundle_summary(
    bundle_dir: Path,
    source: str,
) -> dict[str, Any] | None:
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
            if not child.is_dir() or child.name in live_ids:
                continue
            summary = _build_bundle_summary(child, source="runs")
            if summary is not None and summary["id"] not in live_ids:
                runs.append(summary)

    if ev_path.is_dir():
        for child in sorted(ev_path.iterdir()):
            if not child.is_dir():
                continue
            summary = _build_bundle_summary(child, source="evidence")
            if summary is not None:
                # Keep directory name accessible as id if report.json run_id matches or differs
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

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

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
  <title>Verifiable Revenue Squad — Live Dashboard</title>
  <style>
    :root {
      --bg: #0b1020;
      --bg-elev: #11182c;
      --bg-card: #161f38;
      --bg-hover: #1d2948;
      --border: #263354;
      --border-soft: #1d2744;
      --text: #eef2ff;
      --text-muted: #93a3c7;
      --text-dim: #66789e;
      --accent: #60a5fa;
      --accent-soft: rgba(96, 165, 250, 0.14);
      --green: #34d399;
      --green-soft: rgba(52, 211, 153, 0.14);
      --amber: #fbbf24;
      --amber-soft: rgba(251, 191, 36, 0.16);
      --red: #f87171;
      --red-soft: rgba(248, 113, 113, 0.15);
      --purple: #c084fc;
      --purple-soft: rgba(192, 132, 252, 0.15);
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      --sans: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      --radius: 12px;
      --shadow: 0 10px 30px rgba(0, 0, 0, 0.28);
    }

    * { box-sizing: border-box; }
    html, body {
      margin: 0;
      padding: 0;
      background: var(--bg);
      color: var(--text);
      font-family: var(--sans);
      font-size: 14px;
      line-height: 1.5;
      min-height: 100vh;
    }

    .app-shell {
      display: grid;
      grid-template-columns: 310px 1fr;
      grid-template-rows: 62px 1fr;
      min-height: 100vh;
    }

    .topbar {
      grid-column: 1 / -1;
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 0 22px;
      background: rgba(17, 24, 44, 0.94);
      border-bottom: 1px solid var(--border);
      backdrop-filter: blur(8px);
      position: sticky;
      top: 0;
      z-index: 30;
    }

    .brand {
      display: flex;
      align-items: center;
      gap: 12px;
      font-weight: 700;
      font-size: 15px;
      letter-spacing: -0.01em;
    }

    .brand-icon {
      width: 32px;
      height: 32px;
      border-radius: 9px;
      background: linear-gradient(135deg, #3b82f6, #8b5cf6);
      display: grid;
      place-items: center;
      box-shadow: 0 4px 14px rgba(59, 130, 246, 0.35);
    }

    .brand-sub {
      font-weight: 500;
      font-size: 12px;
      color: var(--text-muted);
      margin-left: 6px;
    }

    .topbar-controls {
      display: flex;
      align-items: center;
      gap: 10px;
    }

    .sync-meta {
      font-size: 12px;
      color: var(--text-muted);
      margin-right: 4px;
    }

    .btn {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      border: 1px solid var(--border);
      background: var(--bg-card);
      color: var(--text);
      border-radius: 8px;
      padding: 6px 12px;
      font-size: 12.5px;
      font-weight: 600;
      cursor: pointer;
      transition: background 0.15s ease, border-color 0.15s ease;
    }
    .btn:hover { background: var(--bg-hover); border-color: #3a4c7a; }
    .btn.active {
      border-color: rgba(52, 211, 153, 0.45);
      background: var(--green-soft);
      color: var(--green);
    }

    .live-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: var(--text-dim);
      display: inline-block;
    }
    .btn.active .live-dot {
      background: var(--green);
      box-shadow: 0 0 0 0 rgba(52, 211, 153, 0.7);
      animation: pulse-green 1.8s infinite;
    }

    @keyframes pulse-green {
      0% { box-shadow: 0 0 0 0 rgba(52, 211, 153, 0.7); }
      70% { box-shadow: 0 0 0 7px rgba(52, 211, 153, 0); }
      100% { box-shadow: 0 0 0 0 rgba(52, 211, 153, 0); }
    }

    @keyframes pulse-amber {
      0% { box-shadow: 0 0 0 0 rgba(251, 191, 36, 0.65); }
      70% { box-shadow: 0 0 0 7px rgba(251, 191, 36, 0); }
      100% { box-shadow: 0 0 0 0 rgba(251, 191, 36, 0); }
    }

    .sidebar {
      background: var(--bg-elev);
      border-right: 1px solid var(--border);
      padding: 16px 14px;
      overflow-y: auto;
      max-height: calc(100vh - 62px);
      position: sticky;
      top: 62px;
    }

    .sidebar-search {
      width: 100%;
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 10px;
      color: var(--text);
      font-size: 12.5px;
      margin-bottom: 14px;
      outline: none;
    }
    .sidebar-search:focus { border-color: var(--accent); }

    .group-label {
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      color: var(--text-dim);
      margin: 12px 4px 8px;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }

    .run-item {
      border: 1px solid transparent;
      background: rgba(22, 31, 56, 0.55);
      border-radius: 10px;
      padding: 10px 11px;
      margin-bottom: 7px;
      cursor: pointer;
      transition: all 0.14s ease;
    }
    .run-item:hover {
      background: var(--bg-hover);
      border-color: var(--border);
    }
    .run-item.selected {
      background: var(--accent-soft);
      border-color: rgba(96, 165, 250, 0.55);
    }

    .run-item-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 5px;
    }

    .run-id {
      font-weight: 650;
      font-size: 13px;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .run-item-meta {
      display: flex;
      align-items: center;
      justify-content: space-between;
      font-size: 11.5px;
      color: var(--text-muted);
      gap: 6px;
    }

    .pill {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      font-size: 11px;
      font-weight: 700;
      letter-spacing: 0.04em;
      padding: 2px 8px;
      border-radius: 999px;
      text-transform: uppercase;
      white-space: nowrap;
    }
    .pill-accepted, .pill-compatible, .pill-passed {
      background: var(--green-soft);
      color: var(--green);
      border: 1px solid rgba(52, 211, 153, 0.3);
    }
    .pill-running, .pill-adapted, .pill-repaired {
      background: var(--amber-soft);
      color: var(--amber);
      border: 1px solid rgba(251, 191, 36, 0.35);
    }
    .pill-running::before {
      content: "";
      width: 6px;
      height: 6px;
      border-radius: 50%;
      background: var(--amber);
      animation: pulse-amber 1.4s infinite;
    }
    .pill-refused, .pill-rejected, .pill-breaking, .pill-failed {
      background: var(--red-soft);
      color: var(--red);
      border: 1px solid rgba(248, 113, 113, 0.35);
    }
    .pill-ambiguous, .pill-info {
      background: var(--purple-soft);
      color: var(--purple);
      border: 1px solid rgba(192, 132, 252, 0.35);
    }
    .pill-neutral {
      background: rgba(147, 163, 199, 0.14);
      color: var(--text-muted);
      border: 1px solid rgba(147, 163, 199, 0.25);
    }

    .main {
      padding: 22px 26px 40px;
      overflow-x: hidden;
      max-width: 1520px;
      width: 100%;
    }

    .empty-state {
      border: 1px dashed var(--border);
      border-radius: var(--radius);
      padding: 48px 24px;
      text-align: center;
      color: var(--text-muted);
      background: var(--bg-elev);
    }

    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(165px, 1fr));
      gap: 12px;
      margin-bottom: 18px;
    }

    .kpi-card {
      background: var(--bg-card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 13px 15px;
      box-shadow: var(--shadow);
    }
    .kpi-label {
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--text-dim);
      margin-bottom: 6px;
    }
    .kpi-val {
      font-size: 20px;
      font-weight: 750;
      letter-spacing: -0.02em;
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .kpi-sub {
      font-size: 11.5px;
      color: var(--text-muted);
      margin-top: 4px;
      display: flex;
      align-items: center;
      gap: 6px;
      flex-wrap: wrap;
    }

    .refusal-banner {
      background: rgba(248, 113, 113, 0.1);
      border: 1px solid rgba(248, 113, 113, 0.42);
      border-radius: var(--radius);
      padding: 13px 16px;
      margin-bottom: 18px;
      display: flex;
      align-items: flex-start;
      gap: 12px;
    }
    .refusal-banner-title {
      font-weight: 700;
      color: var(--red);
      margin-bottom: 2px;
    }
    .refusal-banner-body {
      color: #fecaca;
      font-size: 13px;
    }

    .section-card {
      background: var(--bg-card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 16px 18px;
      margin-bottom: 18px;
      box-shadow: var(--shadow);
    }
    .section-title {
      font-size: 13px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--text-muted);
      margin: 0 0 12px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }

    .pipeline-flow {
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: 10px;
      align-items: stretch;
    }

    .pipe-node {
      position: relative;
      border-radius: 10px;
      padding: 12px 12px;
      border: 1px solid var(--border);
      background: var(--bg-elev);
      cursor: pointer;
      transition: transform 0.12s ease, border-color 0.15s ease, background 0.15s ease;
    }
    .pipe-node:hover {
      transform: translateY(-1px);
      border-color: #415588;
    }
    .pipe-node.completed {
      border-color: rgba(52, 211, 153, 0.45);
      background: rgba(52, 211, 153, 0.08);
    }
    .pipe-node.active {
      border-color: rgba(251, 191, 36, 0.7);
      background: rgba(251, 191, 36, 0.1);
      box-shadow: 0 0 0 1px rgba(251, 191, 36, 0.25);
    }
    .pipe-node.refused {
      border-color: rgba(248, 113, 113, 0.65);
      background: rgba(248, 113, 113, 0.1);
    }
    .pipe-node.repaired {
      border-color: rgba(96, 165, 250, 0.6);
      background: rgba(96, 165, 250, 0.09);
    }
    .pipe-step {
      font-size: 11px;
      font-weight: 700;
      color: var(--text-dim);
      text-transform: uppercase;
      margin-bottom: 4px;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .pipe-name {
      font-weight: 700;
      font-size: 13px;
      margin-bottom: 4px;
    }
    .pipe-detail {
      font-size: 11.5px;
      color: var(--text-muted);
    }

    .tabs {
      display: flex;
      gap: 6px;
      border-bottom: 1px solid var(--border);
      margin-bottom: 16px;
      flex-wrap: wrap;
    }
    .tab-btn {
      background: transparent;
      border: none;
      border-bottom: 2px solid transparent;
      color: var(--text-muted);
      padding: 10px 14px;
      font-size: 13px;
      font-weight: 650;
      cursor: pointer;
      transition: color 0.15s ease, border-color 0.15s ease;
    }
    .tab-btn:hover { color: var(--text); }
    .tab-btn.active {
      color: var(--accent);
      border-bottom-color: var(--accent);
    }

    .tab-panel { display: none; }
    .tab-panel.active { display: block; }

    .grid-2 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(360px, 1fr));
      gap: 16px;
    }

    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12.5px;
    }
    th, td {
      text-align: left;
      padding: 9px 10px;
      border-bottom: 1px solid var(--border-soft);
      vertical-align: top;
    }
    th {
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--text-dim);
      background: rgba(11, 16, 32, 0.38);
    }
    th.sortable { cursor: pointer; user-select: none; }
    th.sortable:hover { color: var(--text); }
    tr:hover td { background: rgba(255, 255, 255, 0.02); }

    .mono { font-family: var(--mono); font-size: 12px; }
    .num { text-align: right; font-variant-numeric: tabular-nums; }

    .audit-box {
      border-radius: 10px;
      padding: 14px 16px;
      margin-bottom: 16px;
      border: 1px solid rgba(52, 211, 153, 0.35);
      background: rgba(52, 211, 153, 0.08);
    }
    .audit-box.rejected {
      border-color: rgba(248, 113, 113, 0.4);
      background: rgba(248, 113, 113, 0.09);
    }

    pre.code-block {
      margin: 0;
      padding: 13px 15px;
      background: #090d1a;
      border: 1px solid var(--border);
      border-radius: 10px;
      font-family: var(--mono);
      font-size: 12px;
      color: #dbeafe;
      overflow-x: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }

    .timeline {
      display: flex;
      flex-direction: column;
      gap: 10px;
    }
    .trace-item {
      border: 1px solid var(--border);
      background: var(--bg-elev);
      border-radius: 10px;
      padding: 10px 13px;
    }
    .trace-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
    }
    .trace-left {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .trace-time {
      font-family: var(--mono);
      font-size: 11.5px;
      color: var(--text-dim);
    }
    details.trace-details {
      margin-top: 8px;
    }
    details.trace-details summary {
      cursor: pointer;
      font-size: 12px;
      color: var(--accent);
      user-select: none;
    }

    .table-toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 12px;
      flex-wrap: wrap;
    }
    .input-ctrl, .select-ctrl {
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 7px 10px;
      color: var(--text);
      font-size: 12.5px;
      outline: none;
    }
    .input-ctrl:focus, .select-ctrl:focus { border-color: var(--accent); }
    .pager {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-top: 12px;
      font-size: 12px;
      color: var(--text-muted);
      gap: 10px;
      flex-wrap: wrap;
    }

    .tool-card {
      border: 1px solid var(--border);
      background: var(--bg-elev);
      border-radius: 10px;
      padding: 10px 12px;
      margin-bottom: 8px;
    }

    @media (max-width: 980px) {
      .app-shell {
        grid-template-columns: 1fr;
        grid-template-rows: 62px auto 1fr;
      }
      .sidebar {
        position: static;
        max-height: 280px;
        border-right: none;
        border-bottom: 1px solid var(--border);
      }
      .pipeline-flow {
        grid-template-columns: 1fr;
      }
    }
  </style>
</head>
<body>
  <div class="app-shell">
    <header class="topbar">
      <div class="brand">
        <div class="brand-icon" aria-hidden="true">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="white" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M3 3v18h18"></path>
            <path d="m7 14 4-4 4 3 5-6"></path>
          </svg>
        </div>
        <span>Verifiable Revenue Squad</span>
        <span class="brand-sub">Pipeline &amp; Audit Telemetry</span>
      </div>
      <div class="topbar-controls">
        <span id="syncMeta" class="sync-meta">Connecting...</span>
        <button id="autoRefreshBtn" class="btn active" type="button" title="Toggle 2s live polling">
          <span class="live-dot"></span>
          <span id="autoRefreshLabel">Live 2s: ON</span>
        </button>
        <button id="manualRefreshBtn" class="btn" type="button">Refresh</button>
      </div>
    </header>

    <aside class="sidebar">
      <input id="runFilter" class="sidebar-search" type="search" placeholder="Filter runs by ID, month, status..." />
      <div id="sidebarContent">
        <div class="empty-state" style="padding: 24px 12px;">Loading runs...</div>
      </div>
    </aside>

    <main class="main" id="mainContent">
      <div class="empty-state">Select a run from the sidebar to inspect live pipeline state, verification checks, trace events, and grouped revenue.</div>
    </main>
  </div>

  <script>
    const state = {
      runs: [],
      selected: null, // { id, source }
      detail: null,
      autoRefresh: true,
      activeTab: 'drift',
      filterText: '',
      rowsQuery: '',
      rowsBorough: 'ALL',
      rowsSortKey: 'revenue_usd',
      rowsSortDir: 'desc',
      rowsPage: 1,
      rowsPageSize: 100,
      pollTimer: null,
    };

    const usdFmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const costFmt = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', minimumFractionDigits: 4, maximumFractionDigits: 6 });
    const intFmt = new Intl.NumberFormat('en-US');

    function escapeHtml(val) {
      if (val === null || val === undefined) return '';
      return String(val)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
    }

    function pillClass(status) {
      const s = String(status || '').toUpperCase();
      if (s === 'ACCEPTED' || s === 'COMPATIBLE' || s === 'PASSED' || s === 'COMPLETED') return 'pill-accepted';
      if (s === 'RUNNING' || s === 'ADAPTED' || s === 'REPAIRED' || s === 'REPAIRING') return 'pill-running';
      if (s === 'REFUSED' || s === 'REJECTED' || s === 'BREAKING' || s === 'FAILED') return 'pill-refused';
      if (s === 'AMBIGUOUS') return 'pill-ambiguous';
      return 'pill-neutral';
    }

    function fmtTime(ts) {
      if (!ts) return '—';
      const d = typeof ts === 'number' ? new Date(ts * 1000) : new Date(ts);
      if (Number.isNaN(d.getTime())) return String(ts);
      return d.toLocaleString();
    }

    function fmtCost(cost) {
      if (cost === null || cost === undefined) return '$0.0000';
      return costFmt.format(Number(cost) || 0);
    }

    async function fetchJson(url) {
      const res = await fetch(url, { cache: 'no-store' });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return res.json();
    }

    async function refreshAll() {
      try {
        const runs = await fetchJson('/api/runs');
        state.runs = Array.isArray(runs) ? runs : [];

        if (!state.selected && state.runs.length > 0) {
          const preferred = state.runs.find(r => r.status === 'RUNNING') || state.runs[0];
          state.selected = { id: preferred.id, source: preferred.source };
        } else if (state.selected) {
          const exists = state.runs.some(r => r.id === state.selected.id && r.source === state.selected.source);
          if (!exists && state.runs.length > 0) {
            state.selected = { id: state.runs[0].id, source: state.runs[0].source };
          }
        }

        renderSidebar();

        if (state.selected) {
          const qs = new URLSearchParams({ id: state.selected.id, source: state.selected.source });
          state.detail = await fetchJson(`/api/run?${qs.toString()}`);
          renderMain();
        } else {
          state.detail = null;
          document.getElementById('mainContent').innerHTML = '<div class="empty-state">No runs found in SQLite or evidence directories yet.</div>';
        }

        document.getElementById('syncMeta').textContent = `Updated ${new Date().toLocaleTimeString()}`;
      } catch (err) {
        document.getElementById('syncMeta').textContent = `Sync error: ${err.message}`;
      }
    }

    function selectRun(id, source) {
      state.selected = { id, source };
      state.rowsPage = 1;
      renderSidebar();
      refreshAll();
    }

    function renderSidebar() {
      const container = document.getElementById('sidebarContent');
      const q = state.filterText.trim().toLowerCase();
      const filtered = state.runs.filter(r => {
        if (!q) return true;
        return [r.id, r.month, r.status, r.current_stage, r.source]
          .some(v => String(v || '').toLowerCase().includes(q));
      });

      const liveRuns = filtered.filter(r => r.source === 'live' || r.source === 'runs');
      const evidenceRuns = filtered.filter(r => r.source === 'evidence');

      const renderGroup = (title, items) => {
        if (items.length === 0) {
          return `<div class="group-label"><span>${escapeHtml(title)}</span><span>0</span></div>
                  <div style="font-size:12px;color:var(--text-dim);padding:4px 6px 10px;">None matching</div>`;
        }
        return `<div class="group-label"><span>${escapeHtml(title)}</span><span>${items.length}</span></div>` +
          items.map(r => {
            const isSel = state.selected && state.selected.id === r.id && state.selected.source === r.source;
            const monthLabel = r.month ? escapeHtml(r.month) : '—';
            const stageLabel = escapeHtml(r.current_stage || '—');
            return `
              <div class="run-item ${isSel ? 'selected' : ''}" data-run-id="${escapeHtml(r.id)}" data-run-source="${escapeHtml(r.source)}">
                <div class="run-item-top">
                  <span class="run-id" title="${escapeHtml(r.id)}">${escapeHtml(r.id)}</span>
                  <span class="pill ${pillClass(r.status)}">${escapeHtml(r.status)}</span>
                </div>
                <div class="run-item-meta">
                  <span>${monthLabel} · ${stageLabel}</span>
                  <span class="mono">${fmtCost(r.total_cost_usd)}</span>
                </div>
              </div>
            `;
          }).join('');
      };

      container.innerHTML = renderGroup('Live / Local Runs', liveRuns) + renderGroup('Evidence Runs', evidenceRuns);
      container.querySelectorAll('.run-item').forEach(el => {
        el.addEventListener('click', () => {
          selectRun(el.getAttribute('data-run-id'), el.getAttribute('data-run-source'));
        });
      });
    }

    function derivePipelineNodes(run, report, trace) {
      const stage = String(run.current_stage || '').toUpperCase();
      const status = String(run.status || '').toUpperCase();
      const repairs = Number(run.repair_attempts || 0);
      const events = Array.isArray(trace) ? trace : [];
      const hasStage = (s) => events.some(e => String(e.stage || '').toUpperCase() === s);
      const hasEvent = (ev) => events.some(e => String(e.event || '').toUpperCase() === ev);

      const profileDone = Boolean(report.profile) || ['PROFILED', 'DRIFT_CHECKED', 'CANONICALIZED', 'REPAIRING', 'COMPLETED', 'REFUSED'].includes(stage) || hasEvent('PROFILE_COMPLETED');
      const driftObj = report.drift_decision || report.drift;
      const driftDone = Boolean(driftObj) || ['DRIFT_CHECKED', 'CANONICALIZED', 'REPAIRING', 'COMPLETED', 'REFUSED'].includes(stage) || hasStage('DRIFT');
      const driftRefused = status === 'REFUSED' && (!driftObj || !['COMPATIBLE', 'ADAPTED'].includes(String(driftObj.status || '').toUpperCase()));

      const queryDone = Boolean(report.generated_sql) || Boolean(report.rows && report.rows.length) || hasStage('QUERY') || ['CANONICALIZED', 'COMPLETED'].includes(stage);
      const verifyObj = report.verification;
      const verifyDone = Boolean(verifyObj) || hasStage('VERIFY') || status === 'ACCEPTED';
      const verifyRejected = verifyObj && String(verifyObj.status || '').toUpperCase() === 'REJECTED';

      const isRunning = status === 'RUNNING';

      const nodes = [
        {
          step: '1. ProfilerAgent',
          tab: 'drift',
          detail: profileDone ? `${intFmt.format((report.profile && report.profile.row_count) || run.source_rows || 0)} rows profiled` : 'Inspecting Parquet schema',
          state: profileDone ? 'completed' : (isRunning ? 'active' : 'pending'),
          badge: profileDone ? 'Done' : (isRunning ? 'Running' : 'Pending'),
        },
        {
          step: '2. DriftAnalystAgent',
          tab: 'drift',
          detail: driftObj ? `${driftObj.status}${driftObj.llm_used ? ' (LLM)' : ' (Rules)'}` : 'Checking schema contract',
          state: driftRefused ? 'refused' : (driftDone ? 'completed' : (isRunning && profileDone ? 'active' : 'pending')),
          badge: driftObj ? driftObj.status : (isRunning && profileDone ? 'Running' : 'Pending'),
        },
        {
          step: '3. QueryBuilderAgent',
          tab: 'verifier',
          detail: repairs > 0 ? `Repaired ${repairs}x · SQL ready` : (queryDone ? 'Canonical view & SQL built' : 'Awaiting drift approval'),
          state: (isRunning && (stage === 'REPAIRING' || (driftDone && !queryDone)))
            ? 'active'
            : (repairs > 0 ? 'repaired' : (queryDone ? 'completed' : 'pending')),
          badge: repairs > 0 ? `${repairs} Repair${repairs > 1 ? 's' : ''}` : (queryDone ? 'Built' : 'Pending'),
        },
        {
          step: '4. IndependentVerifierAgent',
          tab: 'verifier',
          detail: verifyObj ? `${(verifyObj.checks || []).filter(c => c.passed).length}/${(verifyObj.checks || []).length} checks passed` : 'Independent DuckDB + LLM audit',
          state: verifyRejected ? 'refused' : (verifyDone ? 'completed' : (isRunning && queryDone ? 'active' : 'pending')),
          badge: verifyObj ? verifyObj.status : (isRunning && queryDone ? 'Running' : 'Pending'),
        },
        {
          step: '5. Publish / Refusal',
          tab: status === 'REFUSED' ? 'trace' : 'revenue',
          detail: status === 'ACCEPTED' ? 'Report & CSV published' : (status === 'REFUSED' ? 'Output safely refused' : 'Awaiting verification'),
          state: status === 'ACCEPTED' ? 'completed' : (status === 'REFUSED' ? 'refused' : (isRunning && verifyDone ? 'active' : 'pending')),
          badge: status,
        },
      ];
      return nodes;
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

      const modelBadge = report.model || usage.model || (Number(run.llm_calls || usage.llm_calls || 0) > 0
        ? `LLM · ${run.llm_calls || usage.llm_calls} calls`
        : 'Deterministic');

      const revenueVal = run.revenue_usd !== null && run.revenue_usd !== undefined
        ? usdFmt.format(Number(run.revenue_usd))
        : '—';
      const rowsVal = run.source_rows !== null && run.source_rows !== undefined
        ? intFmt.format(Number(run.source_rows))
        : '—';

      const refusalBanner = run.status === 'REFUSED' && (run.refusal_reason || report.refusal_reason)
        ? `<div class="refusal-banner">
             <span class="pill pill-refused">REFUSED</span>
             <div>
               <div class="refusal-banner-title">Pipeline Refused Output</div>
               <div class="refusal-banner-body">${escapeHtml(run.refusal_reason || report.refusal_reason)}</div>
             </div>
           </div>`
        : '';

      const nodes = derivePipelineNodes(run, report, trace);
      const flowHtml = nodes.map(n => `
        <div class="pipe-node ${n.state}" data-jump-tab="${n.tab}">
          <div class="pipe-step">
            <span>${escapeHtml(n.step.split('.')[0])}</span>
            <span class="pill ${pillClass(n.badge)}">${escapeHtml(n.badge)}</span>
          </div>
          <div class="pipe-name">${escapeHtml(n.step.replace(/^\d+\.\s*/, ''))}</div>
          <div class="pipe-detail">${escapeHtml(n.detail)}</div>
        </div>
      `).join('');

      const main = document.getElementById('mainContent');
      main.innerHTML = `
        <div class="kpi-grid">
          <div class="kpi-card">
            <div class="kpi-label">Status</div>
            <div class="kpi-val"><span class="pill ${pillClass(run.status)}">${escapeHtml(run.status)}</span></div>
            <div class="kpi-sub">Stage: <span class="mono">${escapeHtml(run.current_stage || '—')}</span> · ${escapeHtml(run.source)}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Month</div>
            <div class="kpi-val">${escapeHtml(run.month || '—')}</div>
            <div class="kpi-sub">Run: <span class="mono">${escapeHtml(run.id)}</span></div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Revenue (USD)</div>
            <div class="kpi-val">${revenueVal}</div>
            <div class="kpi-sub">${rows.length ? `${intFmt.format(rows.length)} grouped rows` : 'No grouped output'}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Source Rows</div>
            <div class="kpi-val">${rowsVal}</div>
            <div class="kpi-sub">${profile ? `${(profile.columns || []).length} columns profiled` : 'Awaiting profile'}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Repair Attempts</div>
            <div class="kpi-val">${intFmt.format(run.repair_attempts || 0)} <span style="font-size:12px;color:var(--text-dim);font-weight:500;">/ 2 max</span></div>
            <div class="kpi-sub">${(run.repair_attempts || 0) > 0 ? 'Self-healing invoked' : 'Clean first pass'}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Steps</div>
            <div class="kpi-val">${intFmt.format(run.step_count || 0)}</div>
            <div class="kpi-sub">Events logged: ${intFmt.format(trace.length)}</div>
          </div>
          <div class="kpi-card">
            <div class="kpi-label">Tokens &amp; Cost</div>
            <div class="kpi-val">${fmtCost(run.total_cost_usd)}</div>
            <div class="kpi-sub">
              <span>${intFmt.format(run.total_tokens || 0)} tok</span>
              <span class="pill pill-info">${escapeHtml(modelBadge)}</span>
            </div>
          </div>
        </div>

        ${refusalBanner}

        <div class="section-card">
          <div class="section-title">
            <span>Pipeline Execution Flow</span>
            <span style="font-size:11.5px;text-transform:none;font-weight:500;color:var(--text-dim);">Click any stage to jump to details</span>
          </div>
          <div class="pipeline-flow">${flowHtml}</div>
        </div>

        <div class="tabs">
          <button class="tab-btn ${state.activeTab === 'drift' ? 'active' : ''}" data-tab="drift">Schema &amp; Drift</button>
          <button class="tab-btn ${state.activeTab === 'verifier' ? 'active' : ''}" data-tab="verifier">Independent Verifier &amp; Audit</button>
          <button class="tab-btn ${state.activeTab === 'trace' ? 'active' : ''}" data-tab="trace">Live Execution Trace (${trace.length})</button>
          <button class="tab-btn ${state.activeTab === 'revenue' ? 'active' : ''}" data-tab="revenue">Revenue by Zone &amp; Payment (${rows.length})</button>
        </div>

        <div id="tab-drift" class="tab-panel ${state.activeTab === 'drift' ? 'active' : ''}">
          ${renderDriftTab(drift, profile)}
        </div>
        <div id="tab-verifier" class="tab-panel ${state.activeTab === 'verifier' ? 'active' : ''}">
          ${renderVerifierTab(verification, report.generated_sql)}
        </div>
        <div id="tab-trace" class="tab-panel ${state.activeTab === 'trace' ? 'active' : ''}">
          ${renderTraceTab(trace)}
        </div>
        <div id="tab-revenue" class="tab-panel ${state.activeTab === 'revenue' ? 'active' : ''}">
          ${renderRevenueTab(rows)}
        </div>
      `;

      main.querySelectorAll('.tab-btn').forEach(btn => {
        btn.addEventListener('click', () => {
          state.activeTab = btn.getAttribute('data-tab');
          renderMain();
        });
      });

      main.querySelectorAll('.pipe-node').forEach(node => {
        node.addEventListener('click', () => {
          state.activeTab = node.getAttribute('data-jump-tab');
          renderMain();
        });
      });

      bindRevenueHandlers(rows);
      bindCopySqlHandler(report.generated_sql);
    }

    function renderDriftTab(drift, profile) {
      if (!drift && !profile) {
        return '<div class="empty-state">Schema profile and drift analysis have not completed yet.</div>';
      }

      const mappingEntries = drift && drift.mapping ? Object.entries(drift.mapping) : [];
      const reasons = drift && Array.isArray(drift.reasons) ? drift.reasons : [];
      const toolCalls = drift && Array.isArray(drift.tool_calls) ? drift.tool_calls : [];

      const mappingRows = mappingEntries.length
        ? mappingEntries.map(([k, v]) => `<tr><td class="mono">${escapeHtml(k)}</td><td class="mono">${escapeHtml(v)}</td></tr>`).join('')
        : '<tr><td colspan="2" style="color:var(--text-dim);">No column mappings recorded</td></tr>';

      const toolHtml = toolCalls.length
        ? toolCalls.map((tc, idx) => `
            <div class="tool-card">
              <div class="trace-head">
                <div class="trace-left">
                  <span class="pill pill-info">Turn ${escapeHtml(tc.turn ?? idx + 1)}</span>
                  <strong class="mono">${escapeHtml(tc.tool)}</strong>
                  <span class="mono" style="color:var(--text-muted);">${escapeHtml(JSON.stringify(tc.arguments || {}))}</span>
                </div>
              </div>
              <details class="trace-details">
                <summary>Inspect tool result</summary>
                <pre class="code-block" style="margin-top:8px;">${escapeHtml(JSON.stringify(tc.result || {}, null, 2))}</pre>
              </details>
            </div>
          `).join('')
        : '<div style="color:var(--text-dim);font-size:12.5px;">No DriftAgent tool calls (deterministic fast-path or pending).</div>';

      const profileCols = profile && Array.isArray(profile.columns) ? profile.columns : [];
      const profileRows = profileCols.map(c => `
        <tr>
          <td class="mono">${escapeHtml(c.name)}</td>
          <td class="mono">${escapeHtml(c.logical_type)}</td>
          <td class="num">${intFmt.format(c.null_count || 0)} (${Number(c.null_pct || 0).toFixed(2)}%)</td>
          <td class="num">${c.distinct_count !== null && c.distinct_count !== undefined ? intFmt.format(c.distinct_count) : '—'}</td>
          <td class="mono">${escapeHtml(c.min_value ?? '—')} .. ${escapeHtml(c.max_value ?? '—')}</td>
        </tr>
      `).join('');

      return `
        <div class="grid-2">
          <div class="section-card">
            <div class="section-title">
              <span>Drift Decision</span>
              ${drift ? `<span class="pill ${pillClass(drift.status)}">${escapeHtml(drift.status)}</span>` : ''}
            </div>
            ${drift ? `
              <div style="margin-bottom:10px;display:flex;gap:8px;flex-wrap:wrap;align-items:center;">
                <span class="pill pill-neutral">${drift.llm_used ? 'LLM Assisted' : 'Deterministic Match'}</span>
                <span class="mono" style="color:var(--text-dim);font-size:11.5px;">fp: ${escapeHtml((drift.schema_fingerprint || '').slice(0, 16))}…</span>
              </div>
              ${reasons.length ? `<ul style="margin:0 0 14px 18px;padding:0;color:var(--text-muted);">${reasons.map(r => `<li>${escapeHtml(r)}</li>`).join('')}</ul>` : '<p style="color:var(--text-muted);margin:0 0 12px;">All required contract fields matched cleanly.</p>'}
              <table>
                <thead><tr><th>Logical Field</th><th>Mapped Source Column</th></tr></thead>
                <tbody>${mappingRows}</tbody>
              </table>
            ` : '<div style="color:var(--text-dim);">Awaiting DriftAnalystAgent...</div>'}
          </div>

          <div class="section-card">
            <div class="section-title"><span>DriftAgent Tool Calls (${toolCalls.length})</span></div>
            ${toolHtml}
          </div>
        </div>

        ${profile ? `
          <div class="section-card">
            <div class="section-title">
              <span>Source Dataset Profile</span>
              <span class="mono" style="font-size:11.5px;text-transform:none;">${escapeHtml(profile.source_path || '')}</span>
            </div>
            <div style="display:flex;gap:14px;flex-wrap:wrap;margin-bottom:12px;font-size:12.5px;color:var(--text-muted);">
              <span>Rows: <strong style="color:var(--text);">${intFmt.format(profile.row_count || 0)}</strong></span>
              <span>Pickup window: <strong class="mono" style="color:var(--text);">${escapeHtml(profile.min_pickup_datetime || '—')}</strong> → <strong class="mono" style="color:var(--text);">${escapeHtml(profile.max_pickup_datetime || '—')}</strong></span>
              <span>Out-of-month rows: <strong style="color:var(--text);">${intFmt.format(profile.out_of_month_rows || 0)}</strong></span>
            </div>
            <div style="overflow-x:auto;">
              <table>
                <thead><tr><th>Column</th><th>Type</th><th class="num">Nulls</th><th class="num">Distinct (Approx)</th><th>Min .. Max</th></tr></thead>
                <tbody>${profileRows}</tbody>
              </table>
            </div>
          </div>
        ` : ''}
      `;
    }

    function renderVerifierTab(verification, generatedSql) {
      if (!verification && !generatedSql) {
        return '<div class="empty-state">Verification checks and generated SQL are not available yet.</div>';
      }

      const checks = verification && Array.isArray(verification.checks) ? verification.checks : [];
      const metrics = verification && verification.metrics ? verification.metrics : {};
      const errors = verification && Array.isArray(verification.errors) ? verification.errors : [];
      const vStatus = verification ? verification.status : 'PENDING';
      const rejected = String(vStatus).toUpperCase() === 'REJECTED';

      const checkRows = checks.map(c => `
        <tr>
          <td><span class="pill ${c.passed ? 'pill-passed' : 'pill-failed'}">${c.passed ? 'PASSED' : 'FAILED'}</span></td>
          <td class="mono">${escapeHtml(c.name)}</td>
          <td>${escapeHtml(c.detail)}</td>
          <td class="mono" style="max-width:340px;word-break:break-word;">${c.actual !== null && c.actual !== undefined ? escapeHtml(typeof c.actual === 'object' ? JSON.stringify(c.actual) : String(c.actual)) : '—'}</td>
        </tr>
      `).join('');

      return `
        ${verification ? `
          <div class="audit-box ${rejected ? 'rejected' : ''}">
            <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:6px;flex-wrap:wrap;">
              <strong>Finance Audit Sign-Off</strong>
              <span class="pill ${pillClass(vStatus)}">${escapeHtml(vStatus)}</span>
            </div>
            <div style="font-size:13px;color:var(--text);">${escapeHtml(verification.audit_summary || 'Deterministic hard checks completed; no narrative audit summary recorded.')}</div>
            ${errors.length ? `<ul style="margin:8px 0 0 18px;color:#fecaca;">${errors.map(e => `<li>${escapeHtml(e)}</li>`).join('')}</ul>` : ''}
          </div>

          <div class="kpi-grid" style="margin-bottom:16px;">
            <div class="kpi-card"><div class="kpi-label">Output Groups</div><div class="kpi-val">${intFmt.format(metrics.output_groups || 0)}</div></div>
            <div class="kpi-card"><div class="kpi-label">Negative Rows</div><div class="kpi-val">${intFmt.format(metrics.negative_rows || 0)}</div></div>
            <div class="kpi-card"><div class="kpi-label">Zero Rows</div><div class="kpi-val">${intFmt.format(metrics.zero_rows || 0)}</div></div>
            <div class="kpi-card"><div class="kpi-label">Null / Non-Finite</div><div class="kpi-val">${intFmt.format((metrics.null_revenue_rows || 0) + (metrics.nonfinite_revenue_rows || 0))}</div></div>
            <div class="kpi-card"><div class="kpi-label">Out-of-Month</div><div class="kpi-val">${intFmt.format(metrics.out_of_month_rows || 0)}</div></div>
          </div>

          <div class="section-card">
            <div class="section-title"><span>Independent Verifier Checks (${checks.length})</span></div>
            <div style="overflow-x:auto;">
              <table>
                <thead><tr><th>Result</th><th>Check</th><th>Detail</th><th>Actual Metric</th></tr></thead>
                <tbody>${checkRows || '<tr><td colspan="4">No checks recorded</td></tr>'}</tbody>
              </table>
            </div>
          </div>
        ` : ''}

        <div class="section-card">
          <div class="section-title">
            <span>Generated DuckDB SQL</span>
            ${generatedSql ? '<button id="copySqlBtn" class="btn" type="button">Copy SQL</button>' : ''}
          </div>
          ${generatedSql ? `<pre class="code-block">${escapeHtml(generatedSql)}</pre>` : '<div style="color:var(--text-dim);">No SQL generated for this run.</div>'}
        </div>
      `;
    }

    function renderTraceTab(trace) {
      if (!trace || !trace.length) {
        return '<div class="empty-state">No trace events recorded yet.</div>';
      }
      const baseTs = Number(trace[0].timestamp || 0);
      const items = trace.map((ev, i) => {
        const ts = Number(ev.timestamp || 0);
        const delta = baseTs && ts ? `+${(ts - baseTs).toFixed(2)}s` : '';
        return `
          <div class="trace-item">
            <div class="trace-head">
              <div class="trace-left">
                <span class="mono" style="color:var(--text-dim);">#${i + 1}</span>
                <span class="pill pill-info">${escapeHtml(ev.stage)}</span>
                <strong>${escapeHtml(ev.event)}</strong>
              </div>
              <span class="trace-time">${escapeHtml(fmtTime(ev.timestamp))} ${delta ? `(${delta})` : ''}</span>
            </div>
            <details class="trace-details">
              <summary>Payload JSON</summary>
              <pre class="code-block" style="margin-top:8px;">${escapeHtml(JSON.stringify(ev.payload || {}, null, 2))}</pre>
            </details>
          </div>
        `;
      }).join('');
      return `<div class="section-card"><div class="section-title"><span>Chronological Execution Trace</span></div><div class="timeline">${items}</div></div>`;
    }

    function getFilteredSortedRows(rows) {
      const q = state.rowsQuery.trim().toLowerCase();
      const filtered = rows.filter(r => {
        if (state.rowsBorough !== 'ALL' && String(r.pickup_borough || '') !== state.rowsBorough) return false;
        if (!q) return true;
        return [r.pickup_borough, r.pickup_zone, r.payment_type]
          .some(v => String(v || '').toLowerCase().includes(q));
      });

      const key = state.rowsSortKey;
      const dir = state.rowsSortDir === 'asc' ? 1 : -1;
      filtered.sort((a, b) => {
        const va = a[key];
        const vb = b[key];
        if (key === 'revenue_usd' || key === 'trip_count') {
          return (Number(va || 0) - Number(vb || 0)) * dir;
        }
        return String(va || '').localeCompare(String(vb || '')) * dir;
      });
      return filtered;
    }

    function renderRevenueTab(rows) {
      if (!rows || !rows.length) {
        return '<div class="empty-state">No grouped revenue rows available for this run.</div>';
      }
      const boroughs = Array.from(new Set(rows.map(r => r.pickup_borough).filter(Boolean))).sort();
      const filtered = getFilteredSortedRows(rows);
      const totalPages = Math.max(1, Math.ceil(filtered.length / state.rowsPageSize));
      if (state.rowsPage > totalPages) state.rowsPage = totalPages;

      const start = (state.rowsPage - 1) * state.rowsPageSize;
      const pageRows = filtered.slice(start, start + state.rowsPageSize);
      const filteredRev = filtered.reduce((acc, r) => acc + Number(r.revenue_usd || 0), 0);
      const filteredTrips = filtered.reduce((acc, r) => acc + Number(r.trip_count || 0), 0);

      const arrow = (col) => state.rowsSortKey === col ? (state.rowsSortDir === 'asc' ? ' ▲' : ' ▼') : '';

      return `
        <div class="section-card">
          <div class="table-toolbar">
            <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center;">
              <input id="revSearchInput" class="input-ctrl" type="search" value="${escapeHtml(state.rowsQuery)}" placeholder="Search borough, zone, payment..." />
              <select id="revBoroughSelect" class="select-ctrl">
                <option value="ALL">All Boroughs (${boroughs.length})</option>
                ${boroughs.map(b => `<option value="${escapeHtml(b)}" ${state.rowsBorough === b ? 'selected' : ''}>${escapeHtml(b)}</option>`).join('')}
              </select>
            </div>
            <div style="font-size:12.5px;color:var(--text-muted);">
              Matching: <strong style="color:var(--text);">${intFmt.format(filtered.length)}</strong> groups ·
              Revenue: <strong style="color:var(--green);">${usdFmt.format(filteredRev)}</strong> ·
              Trips: <strong style="color:var(--text);">${intFmt.format(filteredTrips)}</strong>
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
                    <td>${escapeHtml(r.pickup_borough)}</td>
                    <td>${escapeHtml(r.pickup_zone)}</td>
                    <td>${escapeHtml(r.payment_type)}</td>
                    <td class="num mono">${usdFmt.format(Number(r.revenue_usd || 0))}</td>
                    <td class="num mono">${intFmt.format(Number(r.trip_count || 0))}</td>
                  </tr>
                `).join('')}
              </tbody>
            </table>
          </div>

          <div class="pager">
            <span>Showing ${filtered.length ? start + 1 : 0}–${Math.min(start + state.rowsPageSize, filtered.length)} of ${intFmt.format(filtered.length)} rows</span>
            <div style="display:flex;gap:8px;">
              <button id="revPrevBtn" class="btn" type="button" ${state.rowsPage <= 1 ? 'disabled' : ''}>Prev</button>
              <span style="padding:6px 4px;">Page ${state.rowsPage} / ${totalPages}</span>
              <button id="revNextBtn" class="btn" type="button" ${state.rowsPage >= totalPages ? 'disabled' : ''}>Next</button>
            </div>
          </div>
        </div>
      `;
    }

    function bindRevenueHandlers(rows) {
      const searchEl = document.getElementById('revSearchInput');
      if (searchEl) {
        searchEl.addEventListener('input', (e) => {
          state.rowsQuery = e.target.value;
          state.rowsPage = 1;
          renderMain();
          const newInput = document.getElementById('revSearchInput');
          if (newInput) {
            newInput.focus();
            newInput.setSelectionRange(newInput.value.length, newInput.value.length);
          }
        });
      }
      const boroughEl = document.getElementById('revBoroughSelect');
      if (boroughEl) {
        boroughEl.addEventListener('change', (e) => {
          state.rowsBorough = e.target.value;
          state.rowsPage = 1;
          renderMain();
        });
      }
      document.querySelectorAll('th.sortable').forEach(th => {
        th.addEventListener('click', () => {
          const key = th.getAttribute('data-sort');
          if (state.rowsSortKey === key) {
            state.rowsSortDir = state.rowsSortDir === 'asc' ? 'desc' : 'asc';
          } else {
            state.rowsSortKey = key;
            state.rowsSortDir = (key === 'revenue_usd' || key === 'trip_count') ? 'desc' : 'asc';
          }
          state.rowsPage = 1;
          renderMain();
        });
      });
      const prevBtn = document.getElementById('revPrevBtn');
      const nextBtn = document.getElementById('revNextBtn');
      if (prevBtn) prevBtn.addEventListener('click', () => { state.rowsPage = Math.max(1, state.rowsPage - 1); renderMain(); });
      if (nextBtn) nextBtn.addEventListener('click', () => {
        const total = Math.max(1, Math.ceil(getFilteredSortedRows(rows).length / state.rowsPageSize));
        state.rowsPage = Math.min(total, state.rowsPage + 1);
        renderMain();
      });
    }

    function bindCopySqlHandler(sql) {
      const btn = document.getElementById('copySqlBtn');
      if (btn && sql && navigator.clipboard) {
        btn.addEventListener('click', async () => {
          try {
            await navigator.clipboard.writeText(sql);
            btn.textContent = 'Copied!';
            setTimeout(() => { btn.textContent = 'Copy SQL'; }, 1400);
          } catch (_) {}
        });
      }
    }

    function updatePolling() {
      if (state.pollTimer) {
        clearInterval(state.pollTimer);
        state.pollTimer = null;
      }
      const btn = document.getElementById('autoRefreshBtn');
      const label = document.getElementById('autoRefreshLabel');
      if (state.autoRefresh) {
        btn.classList.add('active');
        label.textContent = 'Live 2s: ON';
        state.pollTimer = setInterval(refreshAll, 2000);
      } else {
        btn.classList.remove('active');
        label.textContent = 'Live 2s: OFF';
      }
    }

    document.getElementById('autoRefreshBtn').addEventListener('click', () => {
      state.autoRefresh = !state.autoRefresh;
      updatePolling();
    });
    document.getElementById('manualRefreshBtn').addEventListener('click', refreshAll);
    document.getElementById('runFilter').addEventListener('input', (e) => {
      state.filterText = e.target.value;
      renderSidebar();
    });

    updatePolling();
    refreshAll();
  </script>
</body>
</html>
"""
