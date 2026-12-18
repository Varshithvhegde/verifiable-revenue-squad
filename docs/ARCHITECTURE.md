# Architecture and design decisions

## Design principle
A deterministic analytics pipeline with AI-agent-shaped responsibilities. The assignment permits any framework or none. This implementation intentionally uses bounded Python agents and a deterministic state machine instead of introducing an LLM dependency into the critical path. The agent roles are software components with explicit tool access and structured outputs; they do not simulate a free-form chat between personas. It is cheaper, reproducible, auditable, and makes it impossible for a model to invent or silently alter financial arithmetic.

## Agent boundaries
1. **ProfilerAgent** reads the Parquet file through DuckDB and emits schema, row count, null rates, distinct counts and numeric ranges.
2. **DriftAnalystAgent** compares observed columns and types to the versioned YAML contract. It can only resolve explicitly allow-listed aliases. Missing, ambiguous or incompatible fields cause refusal.
3. **QueryBuilderAgent** creates a canonical view and executes a reviewed aggregation. It does not accept free-form SQL from a model.
4. **IndependentVerifierAgent** independently queries the canonical data and checks row-count reconciliation, total-revenue reconciliation, finite amounts and unique output keys. It receives no builder chain-of-thought.

## Revenue contract
Gross passenger trip charges = `SUM(total_amount)` in USD. The source's `total_amount` is authoritative; components are not re-added. Null revenue causes refusal. Negative and zero amounts are retained and counted. Null pickup/payment dimensions are mapped to explicit unknown buckets. Unknown payment codes are retained, not dropped.

## Drift policy
A source schema fingerprint is recorded. The drift analyst only maps allow-listed aliases. One candidate with an accepted type is compatible. Multiple candidates are ambiguous. Missing required fields or incompatible types are breaking. The system refuses ambiguous and breaking drift rather than guessing. New unused columns are recorded by the profiler and do not by themselves break the run.

## Verification independence
The verifier does not consume the builder's explanation, SQL or canonical views. It independently resolves the contract aliases, reconstructs its own canonical and zone-enriched view directly from `raw_trips`, recomputes every output group, the global sum and row counts, and compares each group key, revenue and count. A failed check cannot be waived by the builder.

## Repair and refusal
The orchestrator bounds attempts to at most two repairs after the initial query. Structured verifier errors are logged. This baseline query is static and reviewed, so a deterministic invariant failure is not papered over by changing business semantics; if it persists, the system refuses.

## Durability
SQLite stores run metadata, JSON node artifacts and append-only events. Each artifact is committed transactionally. On resume, the profiler artifact is reused only when the source SHA-256 matches. A completed query output is reused only when the source, zone lookup and revenue contract fingerprints match. The verifier is rerun on resume. Changed sources/configuration invalidate the cached query output.

## Security
All dataset values are untrusted data. They are never interpolated into system instructions or SQL identifiers. SQL identifiers are quoted, values are bound parameters where applicable, and the query executed is static. The database is in-memory and read-only with respect to source Parquet. No shell/code execution tool is exposed to data. The adversarial test inserts prompt-like text into an unused string field and confirms it cannot alter the computation.

## Known limitations
- Optional taxi zone lookup failure falls back to pickup location IDs, clearly labeled; for a named-zone deliverable, provide the official lookup CSV.
- `total_amount` semantics are taken from TLC's source definition and must be defended in the README/walkthrough; this implementation does not claim recognized accounting revenue.
- The verifier checks arithmetic and contract invariants, not business correctness of TLC's source values.
- This is a take-home-sized local implementation, not a hardened multi-tenant service.
