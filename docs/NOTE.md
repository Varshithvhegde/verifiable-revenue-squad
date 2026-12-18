# Technical Note: Verifiable NYC Taxi Revenue Analytics (`revenue-squad`)

## 1. System Overview & Revenue Definition

`revenue-squad` is a verifiable multi-agent analytics pipeline that generates monthly NYC Yellow Taxi revenue summaries from TLC Parquet files using DuckDB for analytical execution and SQLite for durable state. Each accepted run emits `report.json`, `revenue_by_zone_payment.csv`, and an append-only `trace.json`.

**Revenue definition (`revenue_contract.yaml`):** Gross passenger trip charges = `SUM(total_amount)` in **USD**, grouped by `(pickup_borough, pickup_zone, payment_type)`. The source `total_amount` column is authoritative; fare components (`fare_amount`, `tip_amount`, `tolls_amount`, surcharges) are never re-summed, preventing double-counting or divergence from TLC totals. This metric measures gross passenger trip charges, not net recognized accounting revenue.

Contract edge-case policies:
- **Null or non-finite (`NaN`/`Inf`) `total_amount`:** Refuse immediately; never drop or coerce to zero.
- **Negative and zero amounts:** Retain in `SUM(total_amount)` (refunds, adjustments, zero-fare trips) and report row counts in verification metrics.
- **Payment types:** TLC codes `1`–`6` map to standard labels (`Credit card`, `Cash`, `No charge`, `Dispute`, `Unknown`, `Voided trip`), code `0` maps to **`Flex Fare trip`**, missing/blank values map to `Unknown`, and unrecognized non-empty codes are retained rather than dropped.
- **Pickup zones & optional lookup:** Null pickup IDs map to explicit unknown buckets (`UNKNOWN` / `Unknown zone`). When `taxi_zone_lookup.csv` is present, IDs enrich to borough and zone names; otherwise, output falls back to raw IDs labeled `Zone lookup unavailable`.

---

## 2. Agent Boundaries & Why the Split Earns Its Complexity

Decomposing the pipeline into four bounded agents separates **observation**, **drift judgment**, **SQL synthesis**, and **audit**—ensuring no single prompt, bug, or schema change can silently alter financial arithmetic or self-certify invalid output:

- **`ProfilerAgent`:** Runs a single-pass DuckDB scan over `raw_trips` (avoiding N+1 column scans on multi-million-row Parquet files) to compute the SHA-256 source fingerprint, row count, column types, null rates, approximate distinct counts, numeric min/max, pickup/dropoff date-range bounds, and `NaN`/`Inf` counts. Data values are strictly untrusted and never enter prompt instructions.
- **`DriftAnalystAgent`:** Evaluates observed columns against the versioned YAML contract. Deterministic allow-listed alias and type matching resolves known schemas with zero LLM calls. For unseen drift (e.g., an uncatalogued rename), bounded LLM-assisted reasoning inspects **read-only schema and summary-stat tools**—never raw row payloads—and refuses whenever ambiguity or breaking drift exists.
- **`QueryBuilderAgent`:** Builds canonical views (`canonical_trips` → `normalized_trips` → `reportable_trips`) and executes DuckDB aggregation SQL. Queries undergo AST/read-only validation (single `SELECT`/`WITH`, no DDL/DML, quoted identifiers) and a bounded repair loop driven solely by structured verifier feedback—never altering business semantics to pass a check.
- **`IndependentVerifierAgent`:** Isolated from builder reasoning, message history, SQL, and views. It independently resolves contract fields from `raw_trips`, builds its own views, recomputes every group and global aggregate, and reconciles them against builder output.

---

## 3. Drift Handling Policy

| Status | Trigger | System Action |
| :--- | :--- | :--- |
| **`COMPATIBLE`** | Required fields (`pickup_location_id`, `payment_type`, `total_amount`) resolve uniquely via contract allow-lists with accepted types and `row_count > 0`. | Proceed deterministically. |
| **`ADAPTED`** | Unseen column rename or representation resolved unambiguously via contract-compatible schema/stat evidence. | Persist `schema_mapping` and rationale in `trace.json`; proceed to verification. |
| **`AMBIGUOUS`** | Multiple columns match a required field (e.g., both `PULocationID` and `pickup_location_id`) or evidence cannot uniquely disambiguate. | **Refuse** (exit code `2`); escalate for contract update. |
| **`BREAKING`** | Missing required field, unsupported physical type, or `row_count == 0`. | **Refuse** (exit code `2`). |

- **Additive columns:** Unrecognized upstream columns are logged by the profiler as non-breaking additive drift and ignored in aggregation.
- **Type coercion safety:** Canonicalization applies `TRY_CAST` to raw pickup IDs and `total_amount` and **refuses** if any non-null raw value fails coercion, preventing silent `NULL` loss.

---

## 4. Verification Independence, Bounded Cost/Steps, & Durable State

**Verification independence:** `IndependentVerifierAgent` receives only `(raw_trips, zone_lookup, contract, schema_mapping, output_rows)`. It verifies: (1) independent field resolution matches `schema_mapping`, (2) zero null `total_amount` and zero failed `TRY_CAST` coercions, (3) unique `(pickup_borough, pickup_zone, payment_type)` keys, (4) group-by-group revenue and count reconciliation, (5) global `SUM(total_amount)` within `max(0.01, |total| * 1e-9)`, (6) row-count equality, and (7) finite revenues. Failed checks cannot be waived by the builder.

**Bounded execution:** The orchestrator enforces hard ceilings on `max_repairs` (default `2`), `max_steps` (default `25` agent/tool steps), and `max_cost_usd` (default `$0.50` LLM spend, default model `gpt-6-luna`), terminating loops cleanly in refusal if exhausted.

**Durable state (`runs/state.sqlite`):** Uses SQLite `WAL` mode (`synchronous=FULL`) for run metadata, atomic JSON artifacts, and append-only events. On `--resume`, cached `profile` is reused only if Parquet SHA-256 matches; cached `query_output` is reused only if combined `sha256(source + zone_lookup + contract)` matches; verification always re-runs before publishing.

---

## 5. Escalation Judgement & Honest Limitations

**Human escalation (refusal, exit code `2`):** Missing/ambiguous required fields, incompatible types, unsafe `TRY_CAST` coercions, null or `NaN`/`Inf` `total_amount`, persistent verifier mismatches after `max_repairs`, or step/cost exhaustion. Refusals suppress CSV output and persist diagnostics in `report.json` and `trace.json`.

**Honest limitations:**
1. **Upstream semantics:** Checks verify schema and arithmetic reconciliation, not TLC taximeter accuracy or upstream duplicate ingestion.
2. **Zone lookup dependency:** Without `taxi_zone_lookup.csv`, results fall back to numeric IDs (`Zone lookup unavailable`).
3. **Approximate profiling cardinality:** `ProfilerAgent` uses `APPROX_COUNT_DISTINCT` for speed; exact counts come from aggregation and verification.
4. **Local scope:** Single-node DuckDB/SQLite targets monthly batch runs, not multi-tenant orchestration.
