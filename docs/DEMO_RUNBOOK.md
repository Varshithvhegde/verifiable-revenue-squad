# Demo Runbook (`revenue-squad`)

Use `--no-llm` for deterministic offline execution, or set `OPENAI_API_KEY` in `.env` to exercise bounded LLM-assisted drift adaptation, SQL synthesis, and audit summaries.

## 1. Clean pass (2024 & 2025 TLC months)
Run against one 2024 month and one 2025 month using stable run IDs. Preserve `report.json`, `revenue_by_zone_payment.csv`, and `trace.json` under `runs/<run-id>/` (exit code `0`).

```bash
revenue-squad run --month 2024-01 --parquet data/yellow_tripdata_2024-01.parquet --zone-lookup data/taxi_zone_lookup.csv --run-id clean-2024-01
revenue-squad run --month 2025-01 --parquet data/yellow_tripdata_2025-01.parquet --zone-lookup data/taxi_zone_lookup.csv --run-id clean-2025-01
```

## 2. Drift handled
Verify non-breaking schema drift without altering financial semantics:
- **Deterministic allow-listed / additive drift (`COMPATIBLE`):** Rename `PULocationID` to an allow-listed alias such as `pickup_location_id`, or add an unrecognized extra column, and run `revenue-squad run ... --no-llm`. Confirm `report.json` and `trace.json` record `COMPATIBLE` (plus additive column notice) with exit code `0`.
- **Unseen drift (`ADAPTED`, with `OPENAI_API_KEY` enabled):** Rename a required field to an unseen but unambiguous column (e.g., `pu_zone_id`) and confirm `DriftAnalystAgent` resolves it via read-only schema/stat tools as `ADAPTED`, passes `IndependentVerifierAgent`, and logs `tool_calls` in `trace.json`. Do not claim `AMBIGUOUS` or `BREAKING` schemas are accepted.

## 3. Refusal
Remove `total_amount`, introduce `NaN`/null `total_amount` rows, or change `total_amount` to an incompatible type in a synthetic Parquet file and run `revenue-squad run ...`. Confirm exit code `2`, `status: "REFUSED"` in `report.json`, diagnostic events in `trace.json`, and no `revenue_by_zone_payment.csv` output.

## 4. Prompt-like data isolation
Run `pytest tests/test_security.py -q`. It confirms prompt-injection-style strings inside dataset columns are treated strictly as untrusted data and cannot alter `SUM(total_amount)` or force acceptance.

## 5. Durable `--resume`
Run once with `--run-id resume-demo`, then re-run the exact same command with `--resume`:

```bash
revenue-squad run --month 2024-01 --parquet data/yellow_tripdata_2024-01.parquet --zone-lookup data/taxi_zone_lookup.csv --run-id resume-demo --no-llm
revenue-squad run --month 2024-01 --parquet data/yellow_tripdata_2024-01.parquet --zone-lookup data/taxi_zone_lookup.csv --run-id resume-demo --no-llm --resume
```

Verify in `runs/resume-demo/trace.json` that matching SHA-256 fingerprints (`source_fingerprint`, `contract_fingerprint`, `pipeline_fingerprint`) trigger artifact/run reuse (`RESUMED_COMPLETED_RUN` / `RESUMED_ARTIFACT`) without redundant recomputation, while changing the input file invalidates stale cached artifacts.
