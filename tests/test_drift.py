import duckdb

from revenue_squad.orchestrator import SquadOrchestrator


def test_allowlisted_alias_is_compatible(tmp_path):
    p=tmp_path/"alias.parquet"; c=duckdb.connect()
    c.execute("CREATE TABLE t(pickup_location_id INTEGER, paymenttype INTEGER, total_amount DOUBLE)")
    c.execute("INSERT INTO t VALUES (10,1,5.0)")
    c.execute("COPY t TO '"+str(p).replace("\\", "\\\\").replace("'", "\\'")+"' (FORMAT PARQUET)"); c.close()
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2025-02",str(p),None,run_id="alias-drift")
    assert result["status"]=="ACCEPTED"

def test_multiple_alias_candidates_are_ambiguous_and_refused(tmp_path):
    p=tmp_path/"ambiguous.parquet"; c=duckdb.connect()
    c.execute("CREATE TABLE t(PULocationID INTEGER, pickup_location_id INTEGER, payment_type INTEGER, total_amount DOUBLE)")
    c.execute("INSERT INTO t VALUES (10,10,1,5.0)")
    c.execute("COPY t TO '"+str(p).replace("\\", "\\\\").replace("'", "\\'")+"' (FORMAT PARQUET)"); c.close()
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2025-03",str(p),None,run_id="ambiguous-drift")
    assert result["status"]=="REFUSED"
    assert "AMBIGUOUS" in result["reason"]


def test_additive_column_is_detected_and_ignored(tmp_path):
    p=tmp_path/"additive.parquet"; c=duckdb.connect()
    c.execute("CREATE TABLE t(PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE, unexpected_note VARCHAR)")
    c.execute("INSERT INTO t VALUES (10,1,5.0,'new upstream field')")
    c.execute("COPY t TO '"+str(p).replace("\\", "\\\\").replace("'", "\\'")+"' (FORMAT PARQUET)"); c.close()
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2025-05",str(p),None,run_id="additive-drift")
    assert result["status"]=="ACCEPTED"
    import json
    report=json.loads((tmp_path/"runs"/"additive-drift"/"report.json").read_text())
    assert any("additive schema drift" in reason for reason in report["drift_decision"]["reasons"])
