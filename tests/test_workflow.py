from revenue_squad.orchestrator import SquadOrchestrator


def test_clean_run_accepts_and_reconciles(sample_files,tmp_path):
    parquet,zones=sample_files
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2024-01",str(parquet),str(zones),run_id="clean")
    assert result["status"]=="ACCEPTED"
    assert result["metrics"]["source_rows"]==4
    assert result["metrics"]["revenue_usd"]==60.0

def test_missing_required_column_refuses(tmp_path):
    import duckdb
    p=tmp_path/"bad.parquet"; c=duckdb.connect(); c.execute("CREATE TABLE t(PULocationID INTEGER, payment_type INTEGER)"); c.execute("INSERT INTO t VALUES (1,1)"); c.execute("COPY t TO '"+str(p).replace("\\", "\\\\").replace("'", "\\'")+"' (FORMAT PARQUET)"); c.close()
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2025-01",str(p),None,run_id="bad")
    assert result["status"]=="REFUSED"
    assert "total_amount" in result["reason"]

def test_schema_aliases_and_case_are_supported(sample_files,tmp_path):
    parquet,zones=sample_files
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2024-01",str(parquet),str(zones),run_id="alias")
    assert result["status"]=="ACCEPTED"

def test_invalid_pickup_id_refuses_instead_of_coercing(tmp_path):
    import duckdb
    p=tmp_path/"invalid-pickup.parquet"; c=duckdb.connect()
    c.execute("CREATE TABLE t(PULocationID VARCHAR, payment_type INTEGER, total_amount DOUBLE)")
    c.execute("INSERT INTO t VALUES ('not-a-zone-id',1,5.0)")
    c.execute("COPY t TO '"+str(p).replace("\\", "\\\\").replace("'", "\\'")+"' (FORMAT PARQUET)"); c.close()
    result=SquadOrchestrator(db_path=tmp_path/"state.sqlite",output_dir=tmp_path/"runs").run("2025-04",str(p),None,run_id="invalid-pickup")
    assert result["status"]=="REFUSED"
    assert "Unsafe type coercion" in result["reason"]
