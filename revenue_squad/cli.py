from __future__ import annotations
import argparse, json, sys
from pathlib import Path
from .orchestrator import SquadOrchestrator
from .download import download_month, download_zone_lookup

def main(argv=None):
    parser=argparse.ArgumentParser(prog="revenue-squad",description="Verifiable NYC TLC revenue analytics squad")
    sub=parser.add_subparsers(dest="command",required=True)
    run=sub.add_parser("run",help="Run the squad for one month")
    run.add_argument("--month",required=True,help="YYYY-MM")
    run.add_argument("--parquet",help="Local Parquet path; if omitted, download from NYC TLC")
    run.add_argument("--zone-lookup",help="Taxi zone lookup CSV; if omitted, attempt download")
    run.add_argument("--contract",help="Revenue contract YAML")
    run.add_argument("--run-id",help="Stable run ID, useful for resume")
    run.add_argument("--resume",action="store_true",help="Reuse completed durable artifacts when source fingerprint matches")
    run.add_argument("--max-repairs",type=int,default=2,choices=range(0,3))
    run.add_argument("--data-dir",default="data")
    run.add_argument("--output-dir",default="runs")
    run.add_argument("--db",default="runs/state.sqlite")
    args=parser.parse_args(argv)
    try:
        if args.command=="run":
            parquet=Path(args.parquet) if args.parquet else download_month(args.month,args.data_dir)
            zone=Path(args.zone_lookup) if args.zone_lookup else None
            if zone is None:
                try: zone=download_zone_lookup(args.data_dir)
                except Exception as exc: print(f"WARNING: Could not download taxi zone lookup: {exc}",file=sys.stderr)
            if not parquet.exists(): raise FileNotFoundError(parquet)
            if zone and not zone.exists(): raise FileNotFoundError(zone)
            squad=SquadOrchestrator(contract_path=args.contract,db_path=args.db,output_dir=args.output_dir)
            result=squad.run(args.month,str(parquet),str(zone) if zone else None,args.run_id,args.resume,args.max_repairs)
            print(json.dumps(result,indent=2,default=str))
            return 0 if result["status"]=="ACCEPTED" else 2
    except Exception as exc:
        print(f"ERROR: {exc}",file=sys.stderr); return 1
    return 0

if __name__=="__main__": raise SystemExit(main())
