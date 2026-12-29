# Architecture Decision Records (ADRs) — Streaming Payments Lakehouse & Data Contracts

Each record states the decision and then separates **Implemented** (what `src/lakectl/` does and the tests verify) from **Target design (not implemented)** where the production intent goes beyond the reference code.

---

## ADR-001: Producer-Edge YAML Contracts & HMAC PAN Tokenization Before the Broker, Over Schema-on-Read Bronze

- **Status:** Accepted
- **Context:** The "land raw JSON in Bronze, clean it in Silver" pattern has two problems in regulated payments: unannounced producer breaking changes (dropping `amount_minor`, changing a type) surface late in downstream jobs, and raw card Primary Account Numbers (PANs) in storage pull the whole analytical platform into **PCI-DSS scope**.
- **Options Considered:**
  1. Land raw untyped JSON (`schema-on-read`) and mask and cast in Silver.
  2. Enforce a versioned data contract with a `BACKWARD` compatibility check, and tokenize the PAN with keyed `HMAC-SHA256` at the ingress edge, **before** the event reaches the broker or any storage, routing non-conformant events to a redacted DLQ.
- **Decision:** Option 2.
- **Implemented:**
  - Contracts are custom YAML (`contracts/payment_event.v1.yaml`, `v2`, and a breaking `v3` fixture); `SchemaRegistry` checks `BACKWARD` (also `FORWARD` and `FULL`) and `ContractGate` validates each event (types, enums, ranges, Luhn as a contract rule, `event_ts` plausibility, strict ASCII formats on `payment_id` / `merchant_id` / `corridor`, undeclared fields rejected, and a Luhn check on a digit projection as a second layer).
  - Tokens are `tok_` + 32 hex (128 bits) of HMAC-SHA256, key from `LAKECTL_PAN_KEY` (at least 16 characters; a per-run random key is used otherwise and outputs say `pan_key=ephemeral-demo`). Broker records carry no `card_pan` and `publish` refuses one; DLQ payloads are redacted. `S-07`, a heuristic scan of 17 sinks plus file names, finds no PAN.
  - Additive evolution `v1 -> v2` (`sca_3ds_status`, `device_risk_score`) passes (`S-01`); the `v3` rename/removal is rejected (`S-02`).
- **Consequences:**
  - (+) A raw PAN cannot be stored in an identifier field (strict formats) and a rejected value is never copied into a DLQ, so raw PANs should not reach the log, the DLQs, Silver, Gold or metadata (the scan backing this is heuristic); the deterministic token still supports joins on the same card.
  - (+) Producers can add optional fields without coordinating consumer downtime; breaking changes fail fast in the test suite.
  - (-) Contracts must be maintained by hand, and in production the HMAC key needs a KMS-backed secret with rotation, which this repo does not implement.
  - (-) Rejecting any non-card string that holds a Luhn-valid 13-19 digit run (spaces, dashes, dots, underscores, `/` and surrounding letters do not hide it) as `PAN_LIKE_VALUE` is a deliberate privacy trade-off: roughly one in ten random long numeric identifiers passes Luhn and is refused.
  - (-) The synthetic generator keeps raw PANs in memory as the simulated external producer.
- **Target design (not implemented):** a hosted schema registry (Avro / Protobuf / JSON Schema) and a managed key service.

---

## ADR-002: Bounded `120 s` Event-Time Watermark with Explicit Quarantine and Idempotent Dedup, Over Unbounded State or Silent Drop

- **Status:** Accepted
- **Context:** Cross-border packets arrive out of order and brokers deliver at-least-once. Grouping by ingest time misassigns end-of-minute settlements; holding dedup state forever exhausts memory; and the default drop-on-late behaviour of stream processors silently destroys money conservation.
- **Options Considered:**
  1. Window by processing time with append-only writes.
  2. Keep unbounded dedup and window state.
  3. A bounded out-of-orderness watermark `W = max(event_ts) - 120 s`, dedup on `payment_id` with a payload fingerprint and horizon-based eviction, and quarantine of events behind `W`.
- **Decision:** Option 3.
- **Implemented (`watermark.py`):**
  - One global maximum, watermark evaluated per event. `event_ts < W` is quarantined as `LATE_BEYOND_WATERMARK` (PAN-redacted, amounts preserved); out-of-order events within 120 s keep their true 1-minute window (`S-04`, `S-05`).
  - The ledger distinguishes `DUPLICATE_REPLAY` (identical payload) from `DUPLICATE_CONFLICT` (different payload, own bucket). State is evicted `watermark delay + 3,600 s` behind the newest event, so the ledger and window memory is O(horizon) (the committed-id index and the in-memory DLQ lists are not bounded). A replay older than the horizon is a duplicate if it matches an id already committed to Silver (the committed-id index grows with Silver rows) and otherwise lands in the late DLQ as `REPLAY_OR_LATE_BEYOND_HORIZON`; any DLQ re-drive must dedupe against Silver.
  - The watermark can never be advanced past the reference clock plus 60 s (`EVENT_TS_AHEAD_OF_CLOCK`); the clock is the processing clock, never a record field. A watermark-jump guard holds an event more than 3,600 s ahead of the maximum as `WATERMARK_OUTLIER`; automatic resync after repeated leaps is opt-in. The contract also bounds `event_ts` to 60 s ahead of and 24 h behind the processing clock (`S-13` exercises the edge bound, the ceiling and the jump guard separately). Reconciliation fails if more than 5% of events are late.
- **Delivery semantics:** at-least-once with idempotent processing. This is **not** end-to-end exactly-once. Each Silver commit carries a run id and batch index so a restarted process skips committed batches (`S-14`), but the broker is in memory and restart is an O(n) replay of the deterministic stream, with no cross-process lock.
- **Terminology note:** this is bounded out-of-orderness. It is not Beam "allowed lateness" (a post-watermark window grace period), and Flink and Spark compute watermarks differently.
- **Consequences:**
  - (+) Ledger and window state stays bounded; jittered events settle in their true window; stragglers are preserved for later accounting adjustment instead of vanishing.
  - (-) A closed 1-minute window is known complete only `120 s` after its end.
  - (-) A single global watermark means one lagging partition or key is judged against the global maximum.

---

## ADR-003: An Iceberg-style Snapshot Layer over PyArrow Parquet, Instead of Hive-style Parquet Directories

- **Status:** Accepted (as a reference implementation of the idea, not as Apache Iceberg)
- **Context:** Streaming micro-batches need atomic commits, versioned table state, additive schema evolution and safe small-file compaction while readers query the same table. Hive-style directory-partitioned Parquet offers none of these.
- **Options Considered:**
  1. Hive-style Parquet directories repaired with `MSCK REPAIR TABLE`.
  2. A single warehouse's internal tables.
  3. An open table format with immutable metadata, snapshots, column ids and compaction.
- **Decision:** Option 3, implemented here as a small Python layer (`iceberg_store.py`) that uses Iceberg's metadata vocabulary (`format-version: 2`, snapshots, schemas, snapshot log) over PyArrow Parquet. The `pyiceberg` library is not used.
- **Implemented:**
  - One snapshot per commit; a JSON manifest per snapshot with a SHA-256 checked on read; compare-and-swap metadata commits by atomic hard-link creation of a fully written temp file (`CommitConflictError`), hash-chained metadata files, and a SHA-256 per data file verified on read (nothing is signed); `append`, `replace` (compaction) and a copy-on-write `upsert_merge` that the pipeline does not use.
  - Additive schema evolution (schema 0 -> 1, ids 10 and 11) without rewriting files; time travel by snapshot id (`S-08`); `lakectl compact` `6 -> 1` files with unchanged rows and minor-unit sum (`S-09`).
- **Not implemented:** a catalog, partition specs (specs are empty), hidden partitioning, delete files and merge-on-read, snapshot expiry and orphan-file cleanup, and any guarantee for concurrent readers. Reads are by column name, so renames are unsupported. The layout is not readable by Iceberg engines.
- **Consequences:**
  - (+) The design ideas (atomic snapshots, metadata-only evolution, time travel, compaction) are exercised by deterministic tests with no cluster.
  - (-) Everything about real Iceberg (catalogs, REST, engine interoperability, expiry, partition evolution) must be validated on the real format.
- **Target design (not implemented):** Apache Iceberg tables in a catalog (Glue, Unity Catalog or BigLake) with scheduled `expire_snapshots` and orphan-file cleanup.

---

## ADR-004: Integer Minor-Unit Money and a Conservation Gate, Over IEEE-754 Floats

- **Status:** Accepted
- **Context:** `FLOAT`/`DOUBLE` amounts introduce binary representation error (`0.1 + 0.2 = 0.30000000000000004`) and cumulative drift across large aggregations, which fails reconciliation.
- **Options Considered:**
  1. `DOUBLE` with `ROUND(x, 2)` at presentation time.
  2. Decimal strings in payloads.
  3. Signed 64-bit integer minor units (`amount_minor`) with a per-currency conservation equation.
- **Decision:** Option 3.
- **Implemented:**
  - `amount_minor` is an `int` between 1 and `10^10` in the contract. Fees are `(amount_minor * mdr_bps + 5000) // 10000` and FX conversion uses integer micro-rates, `(amount_minor * rate_micros + 500000) // 1000000` (integer half-up). Mart columns are `amount_usd_minor`, `amount_eur_minor`, `window_amount_usd_minor` and `settled_exposure_*_minor`.
  - `reconcile_lakehouse` requires, per currency, `bronze = silver + replays + late + contract DLQ + conflicts + outliers` and `Silver CLEARED = Gold fct_clearing_settlements` (`S-11`), plus the 5% late-share bound.
- **Consequences:**
  - (+) Sums are exact and order-independent in Python and DuckDB.
  - (-) Rounding rules must be repeated wherever the logic is duplicated. The dbt models in this repo do **not** repeat them: they use float division and `round`, so they diverge from the DuckDB marts that the tests verify.

---

## ADR-005: Valid-time SCD Type 2 Point-in-Time Joins Over a Mutable Current-State Dimension (`SCD1`)

- **Status:** Accepted
- **Context:** Merchant risk tiers and fee rates change when compliance reviews finish. In the synthetic data, merchants `M-001`..`M-012` move from `LOW`/180 bps to `HIGH_RISK`/295 bps at `2026-06-01T03:00:00Z`. Joining facts to an overwritten `SCD1` dimension retroactively restates morning fees (+115 bps) and breaks audit reproducibility.
- **Options Considered:**
  1. `SCD Type 1` overwrite of `dim_merchant`.
  2. Stamp merchant attributes onto events at the producer (unavailable when risk data comes from an independent domain).
  3. An `SCD Type 2` dimension with half-open `[valid_from, valid_to)` intervals and a point-in-time join on `event_ts`.
- **Decision:** Option 3.
- **Implemented:** `dim_merchant_scd2` (52 rows) is built in DuckDB from the change log with `valid_to` from `LEAD(effective_ts)`. `int_payments_pit_enriched` left-joins on `merchant_id` and the validity interval; payments with no merchant version are kept and flagged `UNATTRIBUTED`. `S-10` asserts that the pinned `T+01:30` payment gets `LOW`/180 bps, the `T+04:15` payment gets `HIGH_RISK`/295 bps, and no evolving-merchant row is misattributed.
- **Terminology note:** this is valid-time only. There is no recorded-at (system-time) axis, so it is not bitemporal.
- **Consequences:**
  - (+) Rebuilding the marts later reproduces identical fee attribution.
  - (-) Range-inequality joins can skew on large tables unless paired with the equality predicate on `merchant_id` and clustering on `(merchant_id, valid_from)`.
- **Not implemented:** execution of the `dbt/` SCD2 snapshot and marts, which are a separate, diverged implementation.

---

## ADR-006: `sqlglot` Multi-Dialect Transpilation and Reference Terraform, Over Single-Warehouse SQL and Single-Cloud IaC

- **Status:** Accepted
- **Context:** Teams often straddle AWS-native lakes, Databricks and BigQuery. Hand-maintaining a copy of each mart per warehouse invites drift in date math, casts and window functions.
- **Decision:** Author the canonical marts once as DuckDB SQL (`CANONICAL_MART_MODELS` in `marts.py`), transpile with `sqlglot` to **Snowflake**, **Databricks** and **BigQuery**, and re-parse each result in its target dialect. Provide reference Terraform for **AWS** and **Databricks** under `infra/terraform/`.
- **Implemented:**
  - `lakectl transpile --dialect all` produces and re-parses 5 models x 3 dialects (`S-12`). The check proves the output parses; the SQL is never executed on the target warehouses and equal results are not proven.
  - The Terraform modules are format-checked and validated in the GitHub Actions workflow (`terraform fmt -check`, `init -backend=false`, `validate`); they are never planned or applied.
- **Consequences:**
  - (+) Syntax-level portability regressions are caught offline, with no cloud account.
  - (-) Dialect-specific physical tuning (clustering, partitioning) would be added through per-target DDL wrappers, which this repo does not contain. Semantic differences between engines (integer division, time zones, `NULL` ordering) are not tested.
- **Target design (not implemented):** executing the transpiled SQL against real warehouses (or their emulators) and comparing result sets.
