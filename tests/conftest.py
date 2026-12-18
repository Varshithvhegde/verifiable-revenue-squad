import csv
from pathlib import Path
import duckdb
import pytest

@pytest.fixture
def sample_files(tmp_path):
    con=duckdb.connect()
    parquet=tmp_path/"sample.parquet"
    con.execute("CREATE TABLE t(VendorID INTEGER, PULocationID INTEGER, payment_type INTEGER, total_amount DOUBLE)")
    con.execute("INSERT INTO t VALUES (1, 100, 1, 20.0), (2, 100, 2, 10.0), (2, 101, 1, 30.0), (1, NULL, NULL, 0.0)")
    con.execute("COPY t TO '"+str(parquet).replace("\\", "\\\\").replace("'", "\\'")+"' (FORMAT PARQUET)")
    con.close()
    zones=tmp_path/"zones.csv"
    with zones.open("w",newline="") as f:
        w=csv.DictWriter(f,fieldnames=["LocationID","Borough","Zone"]); w.writeheader(); w.writerows([{"LocationID":100,"Borough":"Manhattan","Zone":"Zone A"},{"LocationID":101,"Borough":"Queens","Zone":"Zone B"}])
    return parquet,zones
