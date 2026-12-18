from __future__ import annotations
import json, uuid
from pathlib import Path
from datetime import datetime, timezone
import duckdb
from .agents import ProfilerAgent, DriftAnalystAgent, QueryBuilderAgent, IndependentVerifierAgent
from .contract import load_contract
from .fingerprint import sha256_text
from .db import connect, load_parquet, load_zone_lookup
from .models import DatasetProfile
from .persistence import RunStore

class SquadOrchestrator:
    """Deterministic workflow controller with durable stage artifacts and bounded retries."""
    def __init__(self, contract_path=None, db_path="runs/state.sqlite", output_dir="runs"):
        self.contract=load_contract(contract_path); self.db_path=Path(db_path); self.output_dir=Path(output_dir)
        self.profiler=ProfilerAgent(); self.drift=DriftAnalystAgent(); self.builder=QueryBuilderAgent(); self.verifier=IndependentVerifierAgent()

    def run(self, month: str, parquet_path: str, zone_lookup_path: str | None = None, run_id: str | None = None, resume: bool = False, max_repairs: int = 2) -> dict:
        try:
            datetime.strptime(month, "%Y-%m")
        except ValueError as exc:
            raise ValueError("Month must be YYYY-MM") from exc
        run_id=run_id or f"{month}-{uuid.uuid4().hex[:8]}"
        run_dir=self.output_dir/run_id; run_dir.mkdir(parents=True,exist_ok=True)
        store=RunStore(self.db_path); store.ensure_run(run_id,month)
        con=connect()
        try:
            load_parquet(con,parquet_path)
            has_zones=load_zone_lookup(con,zone_lookup_path)
            store.event(run_id,"STARTED","RUN_STARTED",{"month":month,"source":str(parquet_path)})
            # Reuse only if the source fingerprint is unchanged; otherwise invalidate downstream artifacts.
            from .fingerprint import sha256_file
            source_fp=sha256_file(parquet_path)
            old_profile=store.load(run_id,"profile") if resume else None
            source_unchanged=bool(old_profile and old_profile.get("source_fingerprint") == source_fp)
            if source_unchanged:
                profile=DatasetProfile.model_validate(old_profile)
                store.event(run_id,"PROFILE","RESUMED_ARTIFACT",{"fingerprint":source_fp})
            else:
                profile=self.profiler.run(con,parquet_path,source_fp); store.save(run_id,"profile",profile.model_dump(mode="json"))
                store.set_stage(run_id,"PROFILED",source_fingerprint=source_fp); store.event(run_id,"PROFILE","PROFILE_COMPLETED",{"rows":profile.row_count,"columns":len(profile.columns)})
                # Source changed: stale artifacts must not be reused.
                if old_profile: store.event(run_id,"RESUME","SOURCE_CHANGED_RECOMPUTED",{})
            profile_json=profile.model_dump(mode="json")
            drift=self.drift.run(con,profile,self.contract)
            decision=drift.model_dump(mode="json")
            store.save(run_id,"drift",decision)
            store.set_stage(run_id,"DRIFT_CHECKED",schema_fingerprint=drift.schema_fingerprint)
            store.event(run_id,"DRIFT",drift.status,drift.model_dump(mode="json"))
            if drift.status != "COMPATIBLE":
                return self._refuse(store,run_id,run_dir,f"Schema drift decision: {drift.status}. {'; '.join(drift.reasons)}",profile_json,decision)
            if not has_zones:
                # Location IDs are still reported transparently, but named-zone reporting is preferred.
                store.event(run_id,"ZONE_LOOKUP","NOT_PROVIDED",{"note":"Pickup IDs will be used as zone labels"})
            self.builder.prepare_canonical_view(con,drift.mapping,has_zones)
            malformed_pickup = int(con.execute("SELECT COUNT(*) FROM canonical_trips WHERE pickup_location_raw IS NOT NULL AND pickup_location_id IS NULL").fetchone()[0])
            malformed_amount = int(con.execute("SELECT COUNT(*) FROM canonical_trips WHERE total_amount_raw IS NOT NULL AND total_amount IS NULL").fetchone()[0])
            if malformed_pickup or malformed_amount:
                return self._refuse(store,run_id,run_dir,f"Unsafe type coercion: {malformed_pickup} non-null pickup IDs and {malformed_amount} non-null amounts could not be normalized",profile_json,decision)
            store.set_stage(run_id,"CANONICALIZED")
            # Cache completed query output only when all inputs that affect it are unchanged.
            from .fingerprint import sha256_file
            zone_fp = sha256_file(zone_lookup_path) if zone_lookup_path else "no-zone-lookup"
            pipeline_fp = sha256_text(source_fp + zone_fp + json.dumps(self.contract, sort_keys=True))
            cached_query = store.load(run_id,"query_output") if resume else None
            if cached_query and cached_query.get("pipeline_fingerprint") == pipeline_fp:
                cached_rows = cached_query.get("rows", [])
            else:
                cached_rows = None
            # Build and execute a reviewed deterministic query; retries are bounded and feedback is retained.
            max_repairs=max(0,min(int(max_repairs),2))
            verification=None; output_rows=[]; sql=self.builder.build_sql()
            for attempt in range(max_repairs+1):
                store.event(run_id,"QUERY","QUERY_ATTEMPT",{"attempt":attempt,"sql":sql})
                try:
                    output_rows=cached_rows if (attempt == 0 and cached_rows is not None) else self.builder.execute(con)
                    if attempt == 0 and cached_rows is None:
                        store.save(run_id,"query_output",{"pipeline_fingerprint":pipeline_fp,"rows":output_rows})
                        store.event(run_id,"QUERY","QUERY_OUTPUT_CHECKPOINTED",{"groups":len(output_rows)})
                    verification=self.verifier.run(con,output_rows,self.contract,drift.mapping,has_zones)
                except Exception as exc:
                    store.event(run_id,"QUERY","EXECUTION_ERROR",{"attempt":attempt,"error":str(exc)})
                    verification=None
                    if attempt >= max_repairs:
                        return self._refuse(store,run_id,run_dir,f"Query execution failed after {attempt+1} attempt(s): {exc}",profile_json,decision)
                    feedback=[f"Query execution failed: {exc}"]
                    self.builder.repair(con,drift.mapping,has_zones,feedback)
                    store.event(run_id,"REPAIR","BUILDER_REBUILT_CANONICAL_PLAN",{"attempt":attempt+1,"feedback":feedback})
                    continue
                store.save(run_id,f"verification_attempt_{attempt}",verification.model_dump(mode="json"))
                store.event(run_id,"VERIFY",verification.status,{"attempt":attempt,"errors":verification.errors,"metrics":verification.metrics})
                if verification.status == "ACCEPTED": break
                if attempt < max_repairs:
                    # Feedback is structured and bounded. Query plan is deterministic; a failed invariant
                    # that cannot be repaired by a query change will correctly end in refusal.
                    store.event(run_id,"REPAIR","REPAIR_REQUESTED",{"attempt":attempt+1,"feedback":verification.errors})
                    self.builder.repair(con,drift.mapping,has_zones,verification.errors)
                    store.event(run_id,"REPAIR","BUILDER_REBUILT_CANONICAL_PLAN",{"attempt":attempt+1})
            if not verification or verification.status != "ACCEPTED":
                reason="Verifier rejected output after bounded repair attempts: "+"; ".join(verification.errors if verification else ["No verification result"])
                return self._refuse(store,run_id,run_dir,reason,profile_json,decision)
            report={"status":"ACCEPTED","run_id":run_id,"month":month,"contract_version":self.contract.get("contract_version"),"revenue_definition":self.contract.get("revenue_definition"),"currency":self.contract.get("currency"),"source_fingerprint":source_fp,"schema_fingerprint":drift.schema_fingerprint,"zone_lookup_fingerprint":zone_fp,"schema_mapping":drift.mapping,"drift_decision":decision,"zone_lookup_used":has_zones,"profile":profile_json,"generated_sql":sql,"verification":verification.model_dump(mode="json"),"rows":output_rows,"generated_at":datetime.now(timezone.utc).isoformat()}
            store.save(run_id,"final_report",report); store.set_stage(run_id,"COMPLETED",status="ACCEPTED")
            store.event(run_id,"PUBLISH","REPORT_ACCEPTED",{"groups":len(output_rows),"revenue_usd":verification.metrics["revenue_usd"]})
            self._write_outputs(run_dir,report,store)
            return {"status":"ACCEPTED","run_id":run_id,"report":str(run_dir/"report.json"),"csv":str(run_dir/"revenue_by_zone_payment.csv"),"trace":str(run_dir/"trace.json"),"metrics":verification.metrics}
        finally:
            con.close(); store.close()

    def _refuse(self,store,run_id,run_dir,reason,profile,drift):
        result={"status":"REFUSED","run_id":run_id,"refusal_reason":reason,"profile":profile,"drift":drift,"generated_at":datetime.now(timezone.utc).isoformat()}
        store.save(run_id,"refusal",result); store.set_stage(run_id,"REFUSED",status="REFUSED",refusal_reason=reason); store.event(run_id,"REFUSAL","REPORT_REFUSED",{"reason":reason}); self._write_outputs(run_dir,result,store)
        return {"status":"REFUSED","run_id":run_id,"reason":reason,"report":str(run_dir/"report.json"),"trace":str(run_dir/"trace.json")}

    def _write_outputs(self,run_dir: Path,report: dict,store: RunStore):
        (run_dir/"report.json").write_text(json.dumps(report,indent=2,default=str),encoding="utf-8")
        # Trace is materialized from the same durable journal connection.
        events=store.events(report["run_id"])
        trace=[{"stage":e[0],"event":e[1],"payload":json.loads(e[2]),"timestamp":e[3]} for e in events]
        (run_dir/"trace.json").write_text(json.dumps(trace,indent=2,default=str),encoding="utf-8")
        if report.get("status")=="REFUSED":
            (run_dir/"revenue_by_zone_payment.csv").unlink(missing_ok=True)
            return
        import csv
        rows=report.get("rows",[])
        if rows:
            with (run_dir/"revenue_by_zone_payment.csv").open("w",newline="",encoding="utf-8") as f:
                writer=csv.DictWriter(f,fieldnames=list(rows[0].keys())); writer.writeheader(); writer.writerows(rows)
        else:
            (run_dir/"revenue_by_zone_payment.csv").write_text("pickup_borough,pickup_zone,payment_type,revenue_usd,trip_count\n",encoding="utf-8")
