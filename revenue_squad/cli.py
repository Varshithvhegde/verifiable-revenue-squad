from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from .dashboard import serve_dashboard
from .download import download_month, download_zone_lookup
from .models import BudgetConfig
from .orchestrator import SquadOrchestrator


def _load_dotenv(path: str | Path = ".env") -> None:
    env_path = Path(path)
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if key:
            os.environ.setdefault(key, val)


def main(argv=None):
    _load_dotenv()
    default_model = os.getenv("OPENAI_MODEL") or "gpt-6-luna"
    default_max_steps = int(os.getenv("MAX_STEPS") or 25)
    default_max_cost_usd = float(os.getenv("MAX_COST_USD") or 0.50)

    parser = argparse.ArgumentParser(
        prog="revenue-squad",
        description="Verifiable NYC TLC revenue analytics squad",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="Run the squad for one month")
    run.add_argument("--month", required=True, help="YYYY-MM")
    run.add_argument("--parquet", help="Local Parquet path; if omitted, download from NYC TLC")
    run.add_argument("--zone-lookup", help="Taxi zone lookup CSV; if omitted, attempt download")
    run.add_argument("--contract", help="Revenue contract YAML")
    run.add_argument("--run-id", help="Stable run ID, useful for resume")
    run.add_argument(
        "--resume",
        action="store_true",
        help="Reuse completed durable artifacts when source fingerprint matches",
    )
    run.add_argument("--max-repairs", type=int, default=2, choices=range(3))
    run.add_argument("--data-dir", default="data")
    run.add_argument("--output-dir", default="runs")
    run.add_argument("--db", default="runs/state.sqlite")
    run.add_argument(
        "--no-llm",
        action="store_true",
        help="Disable LLM calls and run in deterministic-only mode",
    )
    run.add_argument("--model", default=default_model, help="OpenAI model name")
    run.add_argument("--max-steps", type=int, default=default_max_steps, help="Maximum agent steps")
    run.add_argument(
        "--max-cost-usd",
        type=float,
        default=default_max_cost_usd,
        help="Maximum estimated LLM cost in USD",
    )
    run.add_argument(
        "--force-download",
        action="store_true",
        help="Re-download Parquet/zone-lookup files even if already cached locally",
    )

    dash = sub.add_parser("dashboard", help="Launch live local observability dashboard")
    dash.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    dash.add_argument("--port", type=int, default=8501, help="Bind port (default: 8501)")
    dash.add_argument("--db", default="runs/state.sqlite", help="SQLite run journal path")
    dash.add_argument("--output-dir", default="runs", help="Local runs directory")
    dash.add_argument("--evidence-dir", default="evidence", help="Committed evidence directory")
    dash.add_argument(
        "--open",
        action="store_true",
        dest="open_browser",
        help="Open the dashboard in the default browser",
    )

    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            parquet = (
                Path(args.parquet)
                if args.parquet
                else download_month(args.month, args.data_dir, force=args.force_download)
            )
            zone = Path(args.zone_lookup) if args.zone_lookup else None
            if zone is None:
                try:
                    zone = download_zone_lookup(args.data_dir, force=args.force_download)
                except Exception as exc:  # noqa: BLE001
                    print(f"WARNING: Could not download taxi zone lookup: {exc}", file=sys.stderr)
            if not parquet.exists():
                raise FileNotFoundError(parquet)
            if zone and not zone.exists():
                raise FileNotFoundError(zone)

            budget = BudgetConfig(
                max_steps=args.max_steps,
                max_cost_usd=args.max_cost_usd,
                model=args.model,
            )
            squad = SquadOrchestrator(
                contract_path=args.contract,
                db_path=args.db,
                output_dir=args.output_dir,
                budget=budget,
                use_llm=not args.no_llm,
            )
            result = squad.run(
                args.month,
                str(parquet),
                str(zone) if zone else None,
                args.run_id,
                args.resume,
                args.max_repairs,
            )
            print(json.dumps(result, indent=2, default=str))
            return 0 if result["status"] == "ACCEPTED" else 2
        if args.command == "dashboard":
            serve_dashboard(
                host=args.host,
                port=args.port,
                db_path=args.db,
                output_dir=args.output_dir,
                evidence_dir=args.evidence_dir,
                open_browser=args.open_browser,
            )
            return 0
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
