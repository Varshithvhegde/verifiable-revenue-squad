# Verifiable Revenue Squad — Verifiable Revenue Analytics

A deterministic-first, multi-agent-style system for producing monthly NYC Yellow Taxi revenue summaries by pickup zone and payment type. It profiles real Parquet data, detects schema drift, applies an explicit revenue contract, executes SQL in DuckDB, independently verifies results, persists evidence, and refuses unsafe outputs.

> **Important design choice:** the assignment allows any framework or none. This implementation uses four bounded Python agents and a deterministic orchestrator rather than placing an LLM in the financial calculation path. Agent boundaries are explicit and each agent uses source-derived data/tools. This avoids hallucinated arithmetic and makes verification reproducible. If you choose to add an LLM for ambiguous drift explanations, its output must remain advisory and must never authorize a mapping or acceptance.

## What is implemented

- **Profiler:** schema, types, row counts, null percentages, distinct counts, numeric ranges and source fingerprint.
- **Drift analyst:** allow-listed canonical mappings; compatible / ambiguous / breaking decisions.
- **Query builder:** canonical views and reviewed SQL aggregation using DuckDB.
- **Independent verifier:** independent source reconstruction, group-by-group revenue and count reconciliation, global SUM, row-count reconciliation, finite values and unique group keys.
- **Repair/refusal:** bounded retries (0–2); persistent verification failure results in refusal. The repair action rebuilds canonical views and reruns the reviewed SQL without changing the business contract.
- **Durability:** SQLite run journal, JSON artifacts and event trace; safe profile reuse by source fingerprint and query-output reuse only when source, zone-lookup and contract fingerprints match.
- **Security:** untrusted data boundary, quoted identifiers, no execution of generated code, prompt-like string regression test.
- **Outputs:** JSON report, CSV revenue table and JSON trace.

## Architecture

```mermaid
flowchart TD
  A[CLI: month + Parquet + contract] --> B[Run controller / durable SQLite journal]
  B --> C[Profiler agent: DuckDB profile]
  C --> D[Drift analyst: contract comparison]
  D --> E{Compatible?}
  E -->|No| R[Refuse + trace]
  E -->|Yes| F[Canonical schema adapter]
  F --> G[Query builder: reviewed SQL]
  G --> H[DuckDB aggregation]
  H --> I[Independent verifier: separate SQL invariants]
  I --> J{Accepted?}
  J -->|Yes| K[Publish JSON + CSV + trace]
  J -->|No, attempts left| L[Bounded repair feedback]
  L --> G
  J -->|No attempts left| R
```

## Quick start

Requirements: Python 3.11+.

```bash
git clone <your-repository-url>
cd verifiable-revenue-squad
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```

Run using automatic downloads from NYC TLC: 

```bash
revenue-squad run --month 2024-01 --run-id clean-2024-01
revenue-squad run --month 2025-01 --run-id clean-2025-01
```

Or provide local files:

```bash
revenue-squad run \
  --month 2024-01 \
  --parquet data/yellow_tripdata_2024-01.parquet \
  --zone-lookup data/taxi_zone_lookup.csv \
  --run-id clean-2024-01
```

NYC TLC monthly Parquet URL pattern: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`. The official taxi zone lookup is downloaded from `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`. Large month files can take time and disk space.

## Revenue definition

**Gross passenger trip charges = `SUM(total_amount)` in USD.** The TLC `total_amount` source field is treated as authoritative. The implementation does not sum fare components again, since doing so could double-count. Tips, surcharges and other components are included or excluded exactly as encoded in the source `total_amount`. This is a trip-charge metric, not a claim about net recognized accounting revenue.

- Null `total_amount`: refuse.
- Null pickup zone / payment type: retain in explicit unknown buckets.
- Negative and zero amounts: retain and report counts.
- Unknown payment codes: retain as their source value (or `Unknown` for missing).
- Missing zone lookup: fall back to location IDs with a clear label; provide the official lookup for named pickup zones.

See [`revenue_squad/contracts/revenue_contract.yaml`](revenue_squad/contracts/revenue_contract.yaml).

## CLI options

```text
revenue-squad run --month YYYY-MM [--parquet PATH] [--zone-lookup PATH]
                [--contract PATH] [--run-id ID] [--resume]
                [--max-repairs 0|1|2] [--data-dir data]
                [--output-dir runs] [--db runs/state.sqlite]
```

A run returns exit code 0 when accepted, 2 when the system refuses, and 1 for an execution/configuration error.

## Outputs

Each run is written to `runs/<run-id>/`:

- `report.json`: contract, source/schema fingerprints, mapping, verifier checks and grouped output (or refusal).
- `revenue_by_zone_payment.csv`: accepted result only.
- `trace.json`: ordered stage events and evidence.
- `runs/state.sqlite`: durable run journal and artifacts.

## Tests

```bash
pip install -e ".[dev]"
pytest
```

Tests cover a clean reconciliation, refusal on missing required revenue field, and prompt-like data isolation.

## Submission evidence checklist

1. Run one actual 2024 month and one actual 2025 month and include their accepted reports/traces.
2. Add a synthetic non-breaking drift fixture (e.g. allow-listed alias) and show it accepted.
3. Add a breaking-drift fixture and show refusal.
4. Include the prompt-like data test result.
5. Demonstrate resume with unchanged source fingerprint.

Do not commit large raw Parquet files or secrets.

## Honest limitations

This repo is a strong local take-home baseline, not a production accounting system. It validates schema and arithmetic invariants, but cannot prove the upstream source's business semantics. The 2024 and 2025 real-data runs must still be executed in your environment before you submit their outputs.
