# Demo runbook

## 1. Clean pass
Run against one 2024 month and one 2025 month. Save each output under a stable run ID and include `report.json` and `trace.json` in the submission.

```bash
revenue-squad run --month 2024-01 --parquet data/yellow_tripdata_2024-01.parquet --zone-lookup data/taxi_zone_lookup.csv --run-id clean-2024-01
revenue-squad run --month 2025-01 --parquet data/yellow_tripdata_2025-01.parquet --zone-lookup data/taxi_zone_lookup.csv --run-id clean-2025-01
```

## 2. Drift handled
Create a test fixture that renames `PULocationID` to an explicitly supported alias `pickup_location_id` or adds a non-breaking extra column. Run it and preserve the drift event in `trace.json`. Do not claim a breaking schema is handled.

## 3. Refusal
Remove `total_amount` or change it to an unsupported type in a synthetic Parquet file. Run the squad and preserve `report.json` showing `REFUSED`.

## 4. Prompt-like data
Run `pytest tests/test_security.py -q`. It proves prompt-like text in a data field is treated as data, not an instruction.

## 5. Resume
Run once with `--run-id resume-demo`, then run the same command with `--resume`. The profile artifact is reused only if the source SHA-256 is unchanged.
