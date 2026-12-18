from __future__ import annotations

from pathlib import Path

import yaml

DEFAULT_CONTRACT = Path(__file__).resolve().parent / "contracts" / "revenue_contract.yaml"

def load_contract(path: str | Path | None = None) -> dict:
    contract_path = Path(path) if path else DEFAULT_CONTRACT
    with contract_path.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict) or not data.get("required_fields"):
        raise ValueError("Revenue contract is missing required_fields")
    return data
