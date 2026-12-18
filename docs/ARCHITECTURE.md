# Architecture and design decisions

## Design principle
A hybrid deterministic-first analytics pipeline with bounded AI agents and an independent audit barrier. Deterministic contract evaluation, DuckDB aggregation, and arithmetic verification form the critical path, while bounded OpenAI tool-calling (`BudgetTracker`: `max_steps`, `max_cost_usd`) handles unseen schema drift, optional read-only SQL synthesis/repair, and concise audit summaries. Running with `--no-llm` (or without `OPENAI_API_KEY`) disables all LLM calls for 100% deterministic offline/CI execution. No model can silently alter business semantics or waive a failed verification check.

## Agent boundaries
1. **ProfilerAgent** streams `raw_trips` via a DuckDB Parquet `VIEW` in a single pass and emits schema, row count, null rates, approximate distinct counts, numeric ranges, `nonfinite_count` (`NaN`/`Inf`), pickup date bounds, and `out_of_month_rows`.
2. **DriftAnalystAgent** compares observed columns and types to the versioned YAML contract (`revenue_contract.yaml`). Known aliases resolve deterministically as `COMPATIBLE` without LLM calls. For unseen drift, bounded LLM-assisted reasoning inspects read-only schema/stat tools (`describe_raw_trips`, `inspect_column_stats` with `[UNTRUSTED_DATA]` sanitization) and passes deterministic type/sanity guards to produce `ADAPTED`; `AMBIGUOUS` or `BREAKING` drift causes refusal.
3. **QueryBuilderAgent** builds canonical DuckDB views (`canonical_trips` → `normalized_trips` → `reportable_trips`), validates queries with `validate_safe_select_sql` (read-only `SELECT`/`WITH` over `reportable_trips`, no DDL/DML/IO, quoted identifiers), and executes aggregation SQL (with optional bounded LLM synthesis/repair falling back to reviewed static SQL).
4. **IndependentVerifierAgent** is strictly isolated from builder SQL, prompts, and reasoning. It independently resolves contract fields from `raw_trips`, builds its own `verifier_*` views, runs `raw_source_reconciliation` directly against `raw_trips` (without joins), reconciles every group and global sum/row count, enforces finite/non-null revenue and `month_consistency`, and optionally adds an isolated LLM `audit_summary` that cannot flip `REJECTED` to `ACCEPTED`.

## Revenue contract
Gross passenger trip charges = `SUM(total_amount)` in USD. The source's `total_amount` is authoritative; components are not re-added. Null or non-finite (`NaN`/`Inf`) revenue causes refusal. Negative and zero amounts are retained and counted. Payment code `0` maps to `Flex Fare trip`, `1`–`6` map to standard TLC labels, null/blank dimensions map to explicit unknown buckets, and unrecognized payment codes are retained rather than dropped.

## Drift policy
A source schema fingerprint is recorded. Allow-listed unique matches with accepted types are `COMPATIBLE`. Multiple allow-list candidates are `AMBIGUOUS` (refused). Missing required fields or incompatible types are `BREAKING` (refused), unless bounded LLM tool analysis + deterministic guards safely resolve an unseen non-breaking rename as `ADAPTED`. New unused columns are recorded as non-breaking additive drift and ignored.

## Verification independence
The verifier never consumes the builder's explanation, SQL, or canonical views. It independently resolves the contract aliases (falling back to `adapted_mapping` only for `ADAPTED` unseen columns), reconstructs `verifier_trips` directly from `raw_trips`, verifies `raw_source_reconciliation` directly on `raw_trips`, and compares every group key, revenue, and trip count. A failed check cannot be waived by the builder.

## Repair, budgets, and refusal
The orchestrator bounds query repair attempts (`max_repairs`, default `2`) and enforces `BudgetTracker` ceilings (`max_steps`, `max_cost_usd`). Structured verifier errors drive bounded `QueryBuilderAgent.repair` cycles without changing business semantics; persistent failures or `BudgetExceededError` end in `REFUSED` (exit code `2`) with full trace evidence.

## Durability
SQLite (`runs/state.sqlite` in `WAL` mode, `synchronous=FULL`) stores run metadata, JSON node artifacts, and append-only events. On `--resume`, cached `profile` is reused only when `source_fingerprint` (and run `month`) match, `drift` when source and contract fingerprints match, `query_output` when `pipeline_fingerprint` matches (re-running verification), and `final_report` (`RESUMED_COMPLETED_RUN`) when `pipeline_fingerprint` matches an `ACCEPTED` run. Changed inputs invalidate stale cached artifacts.

## Security
All dataset values are untrusted data. They are never interpolated into SQL identifiers or system instructions; tool-inspected sample values are sanitized and tagged `[UNTRUSTED_DATA]` (truncated to 40 chars). SQL identifiers are double-quoted, parameters are bound (`?`), `validate_safe_select_sql` enforces read-only `SELECT`/`WITH` over `reportable_trips`, DuckDB streams Parquet read-only, and prompt-injection tests confirm payload text cannot alter `SUM(total_amount)`.

## Known limitations
- Optional taxi zone lookup failure falls back to pickup location IDs (`Zone lookup unavailable`); for a named-zone deliverable, provide `taxi_zone_lookup.csv`.
- `total_amount` semantics come from TLC's source definition; this implementation does not claim net recognized accounting revenue.
- The verifier checks arithmetic and contract invariants, not business correctness of TLC's source values.
- Single-node DuckDB/SQLite targets monthly batch runs, not a hardened multi-tenant service.
