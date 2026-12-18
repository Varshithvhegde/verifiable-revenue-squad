from __future__ import annotations
from pathlib import Path
from urllib.request import Request, urlopen
import shutil

TLC_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

def download_file(url: str, destination: str | Path) -> Path:
    dest=Path(destination); dest.parent.mkdir(parents=True,exist_ok=True)
    tmp=dest.with_suffix(dest.suffix+".part")
    req=Request(url,headers={"User-Agent":"verifiable-revenue-squad/0.1 (assignment data downloader)"})
    try:
        with urlopen(req,timeout=60) as response, tmp.open("wb") as out:
            shutil.copyfileobj(response,out)
        if tmp.stat().st_size == 0: raise RuntimeError("Downloaded file is empty")
        tmp.replace(dest)
    except Exception:
        tmp.unlink(missing_ok=True); raise
    return dest

def download_month(month: str, data_dir: str | Path="data") -> Path:
    if len(month)!=7 or month[4]!="-" or not (month[:4].isdigit() and month[5:].isdigit() and 1<=int(month[5:])<=12):
        raise ValueError("Month must be YYYY-MM")
    return download_file(TLC_BASE.format(month=month),Path(data_dir)/f"yellow_tripdata_{month}.parquet")

def download_zone_lookup(data_dir: str | Path="data") -> Path:
    return download_file(ZONE_URL,Path(data_dir)/"taxi_zone_lookup.csv")
