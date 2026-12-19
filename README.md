# Verifiable Revenue Squad (`verifiable-revenue-squad`)

A verifiable, bounded multi-agent analytics pipeline for producing monthly NYC Yellow Taxi revenue summaries by pickup zone and payment type. It streams TLC Parquet data through DuckDB, profiles data quality, detects and classifies schema drift, enforces an explicit YAML revenue contract, executes read-only SQL with a bounded repair loop, independently verifies every aggregate, persists durable WAL state in SQLite, and refuses unsafe outputs.

> **Design philosophy:** Deterministic financial arithmetic and independent verification come first. LLM reasoning is bounded to unseen schema drift analysis, optional SQL synthesis (gated by strict read-only SQL validation), and concise audit summaries—never altering revenue semantics or overriding failed verification checks. Run with `--no-llm` (or without `OPENAI_API_KEY`) for a 100% deterministic offline/CI mode.

## Architecture & Agent Responsibilities

```mermaid
flowchart TD
  A[CLI: revenue-squad run] --> B[Orchestrator + BudgetTracker + SQLite WAL]
  B --> C[ProfilerAgent: single-pass DuckDB scan]
  C --> D[DriftAnalystAgent: allow-list + bounded LLM tools]
  D --> E{COMPATIBLE or ADAPTED?}
  E -->|No: AMBIGUOUS / BREAKING| R[Refuse: exit 2 + trace]
  E -->|Yes| F[QueryBuilderAgent: canonical views + safe SQL]
  F --> G[DuckDB aggregation]
  G --> H[IndependentVerifierAgent: isolated raw_trips audit]
  H --> I{ACCEPTED?}
  I -->|Yes| K[Publish report.json + CSV + trace.json]
  I -->|No, repairs & budget left| L[Bounded repair from verifier feedback]
  L --> F
  I -->|No| R
```

1. **`ProfilerAgent`**: Performs a single-pass scan over the streaming DuckDB `VIEW raw_trips` (`read_parquet`) to compute SHA-256 source fingerprints, row count, null rates, approximate distinct counts, numeric min/max, `NaN`/`Inf` counts (`nonfinite_count`), pickup date bounds, and `out_of_month_rows`.
2. **`DriftAnalystAgent`**: Compares observed columns against [`revenue_squad/contracts/revenue_contract.yaml`](revenue_squad/contracts/revenue_contract.yaml). Standard allow-listed schemas resolve deterministically as `COMPATIBLE` with zero LLM tokens. Unseen drift can invoke a bounded OpenAI tool loop (`describe_raw_trips`, `inspect_column_stats` with `[UNTRUSTED_DATA]` sanitization) + deterministic type/sanity guards to emit `ADAPTED`, while refusing `AMBIGUOUS` or `BREAKING` drift.
3. **`QueryBuilderAgent`**: Materializes canonical DuckDB views (`canonical_trips` → `normalized_trips` → `reportable_trips`), validates queries with `validate_safe_select_sql` (single `SELECT`/`WITH`, no DDL/DML/IO, quoted identifiers), and supports a bounded repair loop driven by structured verifier feedback.
4. **`IndependentVerifierAgent`**: Strictly isolated from builder SQL, prompts, and reasoning. It independently resolves contract fields from `raw_trips`, recomputes all groups and totals, runs `raw_source_reconciliation` directly against `raw_trips` (without joins), checks `month_consistency` (>5% out-of-month fails), and enforces finite/non-null revenue. An optional isolated LLM `audit_summary` cannot flip `REJECTED` to `ACCEPTED`.
5. **Durability & Bounded Execution**: `runs/state.sqlite` (SQLite `WAL` mode, `synchronous=FULL`) checkpoints run state, JSON artifacts, and append-only events. `--resume` safely reuses cached `profile`, `drift`, `query_output`, or `final_report` only when the relevant SHA-256 fingerprints match. Execution is capped by `--max-repairs`, `--max-steps`, and `--max-cost-usd`.

For a deeper engineering walkthrough, see [`docs/NOTE.md`](docs/NOTE.md) and [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

---

## 10-Minute Quickstart

Requirements: **Python 3.11+**.

```bash
git clone https://github.com/Varshithvhegde/verifiable-revenue-squad.git
cd verifiable-revenue-squad
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```

### Environment & OpenAI Setup (Optional)

Copy `.env.example` to `.env` (automatically loaded by the CLI):

```env
OPENAI_API_KEY=sk-...
OPENAI_MODEL=gpt-6-luna
MAX_COST_USD=0.50
MAX_STEPS=25
```

- **With `OPENAI_API_KEY`:** Enables bounded LLM assistance for unseen drift, SQL synthesis/repair, and audit summaries within `MAX_STEPS` and `MAX_COST_USD`.
- **Offline / CI deterministic mode (`--no-llm`):** Leave `OPENAI_API_KEY` empty or pass `--no-llm` to run purely deterministically with zero API calls.

### Run the Pipeline

Auto-download NYC TLC Parquet and taxi zone lookup:

```bash
revenue-squad run --month 2024-01 --run-id clean-2024-01 --no-llm
revenue-squad run --month 2025-01 --run-id clean-2025-01
```

Or pass local files:

```bash
revenue-squad run \
  --month 2024-01 \
  --parquet data/yellow_tripdata_2024-01.parquet \
  --zone-lookup data/taxi_zone_lookup.csv \
  --run-id clean-2024-01
```

TLC source URLs:
- Monthly Parquet: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`
- Zone lookup: `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`

---

## Revenue Definition

**Gross passenger trip charges = `SUM(total_amount)` in USD**, grouped by `(pickup_borough, pickup_zone, payment_type)`. The TLC `total_amount` column is authoritative; fare components are never re-summed to avoid double-counting. This measures gross trip charges, not net recognized accounting revenue.

- **Null or `NaN`/`Inf` `total_amount`:** Refuse (`REFUSED`).
- **Negative and zero amounts:** Retained in `SUM(total_amount)` and reported in `verification.metrics` (`negative_rows`, `zero_rows`).
- **Payment type codes:** `0` → `Flex Fare trip`, `1` → `Credit card`, `2` → `Cash`, `3` → `No charge`, `4` → `Dispute`, `5` → `Unknown`, `6` → `Voided trip`, missing/blank → `Unknown`, other non-empty codes retained as-is.
- **Pickup zone & optional lookup:** Null pickup IDs map to explicit unknown buckets (`UNKNOWN` / `Unknown zone`). Without `taxi_zone_lookup.csv`, results fall back to raw location IDs labeled `Zone lookup unavailable`.

See [`revenue_squad/contracts/revenue_contract.yaml`](revenue_squad/contracts/revenue_contract.yaml).

---

## CLI Reference & Exit Codes

```text
revenue-squad run --month YYYY-MM [--parquet PATH] [--zone-lookup PATH]
                  [--contract PATH] [--run-id ID] [--resume]
                  [--max-repairs 0|1|2] [--no-llm] [--model gpt-6-luna]
                  [--max-steps 25] [--max-cost-usd 0.50] [--force-download]
                  [--data-dir data] [--output-dir runs] [--db runs/state.sqlite]
```

| Exit Code | Meaning |
| :--- | :--- |
| **`0`** | `ACCEPTED` — all contract, drift, and independent verification checks passed. |
| **`1`** | Execution or configuration error (bad arguments, missing file, I/O failure). |
| **`2`** | `REFUSED` — breaking/ambiguous drift, unsafe coercion, null/non-finite revenue, verification failure, or step/cost budget exceeded. |

## Outputs (`runs/<run-id>/`)

- `report.json`: contract metadata, SHA-256 fingerprints, schema mapping, drift decision, verifier checks, LLM usage, and grouped rows (or refusal reason).
- `revenue_by_zone_payment.csv`: grouped revenue table (written only on `ACCEPTED`; removed on `REFUSED`).
- `trace.json`: ordered append-only stage events from `runs/state.sqlite`.
- `runs/state.sqlite`: durable SQLite WAL journal and cached node artifacts.

## Live Observability Dashboard (Optional)

While the primary pipeline entrypoint remains `revenue-squad run ...`, you can launch a zero-dependency local web UI to inspect live and completed runs in real time from `runs/state.sqlite`, `runs/`, and `evidence/`:

```bash
revenue-squad dashboard --port 8501 --open
```

```text
revenue-squad dashboard [--host 127.0.0.1] [--port 8501]
                        [--db runs/state.sqlite] [--output-dir runs]
                        [--evidence-dir evidence] [--open]
```

It auto-refreshes every 2 seconds with an interactive 4-stage pipeline strip, live run launcher, schema/drift tool calls, the 12 independent verifier checks + audit summary, human-readable execution trace events, searchable grouped revenue tables, and interactive architecture walkthrough slides at `http://127.0.0.1:8501/walkthrough`.

## Submission Evidence

Committed live `gpt-6-luna`-verified artifact bundles live under `evidence/` (`report.json`, `revenue_by_zone_payment.csv`, `trace.json` — no `.parquet` or `.sqlite` files):

| Bundle | Status | Drift | Source Rows | Output Groups | Total Revenue (USD) |
| :--- | :--- | :--- | ---: | ---: | ---: |
| [`evidence/2024-01/`](evidence/2024-01/report.json) | `ACCEPTED` | `COMPATIBLE` | 2,964,624 | 1,102 | $79,456,384.28 |
| [`evidence/2025-01/`](evidence/2025-01/report.json) | `ACCEPTED` | `COMPATIBLE` | 3,475,226 | 1,150 | $89,005,026.80 |
| [`evidence/drift_handled/`](evidence/drift_handled/report.json) | `ACCEPTED` | `ADAPTED` | 6 | 6 | $100.50 |
| [`evidence/refusal/`](evidence/refusal/report.json) | `REFUSED` | `BREAKING` | — | — | — |

## Tests & Demo Scenarios

```bash
pytest -v
```

See [`docs/DEMO_RUNBOOK.md`](docs/DEMO_RUNBOOK.md) for the step-by-step walkthrough covering clean 2024/2025 runs, drift handling, refusal, prompt-like data isolation, and `--resume`. Do not commit large raw Parquet files or `.env` secrets.

## Honest Limitations

- Validates schema, contract invariants, and arithmetic reconciliation—not upstream TLC taximeter accuracy or duplicate ingestion.
- Without `taxi_zone_lookup.csv`, output degrades to numeric pickup IDs (`Zone lookup unavailable`).
- `ProfilerAgent` uses `APPROX_COUNT_DISTINCT` for single-pass speed; exact group counts come from aggregation and verification.
- Single-node in-memory/streaming DuckDB + local SQLite targets monthly batch runs, not multi-tenant orchestration.
