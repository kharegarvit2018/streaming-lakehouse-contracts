# Architecture Decision Records (ADRs) — Streaming Payments Lakehouse & Data Contracts

---

## ADR-001: Producer-Side `BACKWARD` Schema Contracts & Ingress HMAC PAN Tokenization Over Schema-on-Read Bronze

- **Status:** Accepted
- **Context:** Traditional "dump raw JSON into Bronze, clean it in Silver" pipelines fail in regulated payments for two reasons: (1) unannounced producer breaking changes (dropping `amount_minor` or changing `currency` types) surface hours later inside downstream `dbt` jobs, and (2) landing raw 16-digit card Primary Account Numbers (PANs) in Bronze Parquet pulls the entire analytical Lakehouse and every data analyst into **PCI-DSS Scope**.
- **Options Considered:**
  1. Land raw untyped JSON strings into Bronze (`schema-on-read`) and apply regex masking + type casting in Silver.
  2. Enforce a versioned JSON/Avro Schema Contract Registry (`BACKWARD` compatibility mode) plus deterministic keyed `HMAC-SHA256` PAN tokenization at the Zone 2 ingress boundary before any Lakehouse write, routing non-conformant payloads to `bronze.dlq_quarantine`.
- **Decision:** Option 2.
- **Consequences:**
  - (+) **Zero PCI contamination:** Raw Luhn-valid PANs never touch S3/Parquet (`raw_pan_leaks = 0` verified by `S-04`), while deterministic `pan_token` preserves velocity/fraud joinability across sessions.
  - (+) **Safe additive evolution:** Producers can add optional nullable fields in `v2` (`fx_quote_id`, `regulatory_corridor`) without coordinating consumer downtime (`S-01`), while breaking removals fail fast in CI (`S-02`).
  - (-) Requires maintaining explicit contract manifests (`contracts/payment_event.v1.json`, `v2.json`) and KMS-backed secret rotation for the HMAC key in production.

---

## ADR-002: Bounded `120s` Event-Time Watermark + Explicit Straggler Quarantine Over Unbounded State or Silent Drop

- **Status:** Accepted
- **Context:** Cross-border payment packets arrive out of order due to switch retries and regional telemetry lag, while Kafka/Redpanda guarantees at-least-once delivery (`~5%` replay duplicates under broker failover). Grouping by `ingest_ts` misassigns end-of-minute settlements; holding state forever causes OOM crashes in Spark executors; and `Spark Structured Streaming`'s default drop-on-late behavior silently destroys money conservation.
- **Options Considered:**
  1. Window by processing wall-clock (`ingest_ts`) with append-only writes.
  2. Retain unbounded deduplication and window state across all historical keys.
  3. Advance an event-time watermark `W(t) = max(event_ts) - 120s` with bounded `payment_id` deduplication state, emitting closed windows immutably and routing valid events where `event_ts < W(t)` to `bronze.dlq_quarantine` (`reason = 'LATE_BEYOND_WATERMARK'`).
- **Decision:** Option 3.
- **Consequences:**
  - (+) **Bounded memory + exact auditability:** State store memory stays proportional to the active `120s` horizon; jittered packets (`<= 120s`) settle in their true historical window (`S-06`), and extreme stragglers (`> 120s`) are preserved in `bronze.dlq_quarantine` for formal T+1 accounting adjustment rather than silently disappearing (`S-07`, `S-08`).
  - (-) Downstream T+0 intraday dashboards have a predictable `120s` watermark completeness delay before a 1-minute settlement window closes.

---

## ADR-003: Apache Iceberg Format v2 Over Hive-Partitioned Parquet

- **Status:** Accepted
- **Context:** Streaming pipelines require frequent micro-batch appends, idempotent `MERGE INTO` upserts, background small-file compaction, and schema evolution—all while BI and `dbt` readers query the same tables concurrently. Raw Hive-partitioned Parquet (`s3://bucket/table/dt=2026-12-28/*.parquet`) lacks atomic commits, exposes half-written compactions, breaks when columns are renamed/reordered, and requires expensive `LIST` operations on S3.
- **Options Considered:**
  1. Hive-style directory-partitioned Parquet managed via `MSCK REPAIR TABLE`.
  2. Proprietary single-warehouse internal tables (e.g., Snowflake internal stage tables only).
  3. **Apache Iceberg v2** open table format with immutable metadata JSON, manifest lists, column `field_id` evolution, hidden partitioning (`days(event_ts)`), and snapshot-isolated bin-pack compaction.
- **Decision:** Option 3 (with Databricks `Delta UniForm` / `Unity Catalog` Iceberg interoperability supported in Terraform).
- **Consequences:**
  - (+) **Zero-rewrite schema evolution & safe compaction:** Adding `v2` columns updates metadata only (`S-01`), and `lakectl compact` replaces 24 micro-files with 3 target files in `snap_3` while concurrent readers and `VERSION AS OF snap_1` time-travel queries remain 100% consistent (`S-09`, `S-10`).
  - (+) **Multi-engine openness:** The exact same S3 Parquet data files are readable by Spark, Trino/Athena, Snowflake Iceberg Tables, Databricks Unity Catalog, and BigQuery BigLake.
  - (-) Requires scheduled `expire_snapshots` and `remove_orphan_files` maintenance jobs to bound historical S3 storage costs.

---

## ADR-004: Integer Minor-Unit Monetary Representation + Conservation Gate Over IEEE-754 Floats

- **Status:** Accepted
- **Context:** Storing clearing amounts as `FLOAT` / `DOUBLE` introduces binary representation errors (`0.1 + 0.2 = 0.30000000000000004`), causing cumulative cent drift across multi-million-row window aggregations and failing financial reconciliation gates.
- **Options Considered:**
  1. IEEE-754 `DOUBLE` with `ROUND(x, 2)` at presentation time.
  2. Arbitrary-precision stringified decimals in JSON payloads.
  3. Signed 64-bit **integer minor units** (`amount_minor: int`, `fee_minor: int`, `currency_exponent: int = 2`) paired with an automated per-currency conservation equation (`ingress_valid == silver_cleared + dlq_late`).
- **Decision:** Option 3 (converting to exact `NUMERIC(18, 2)` / `DECIMAL(18, 2)` only at executive presentation views if required).
- **Consequences:**
  - (+) **Mathematically exact arithmetic:** `SUM(amount_minor)` is associative, commutative, and hardware-exact across Python, PySpark, DuckDB/SQLite, Snowflake, Databricks, and BigQuery (`cent_drift = 0` across all 6 currencies in `S-08`).
  - (-) Fee basis-point calculation (`(amount_minor * fee_bps + 5000) // 10000` half-up integer rounding) must be explicitly documented and tested in `dbt` macros so Python and SQL engines match to the exact minor unit.

---

## ADR-005: Bitemporal `dbt` SCD Type-2 Point-in-Time Joins Over Mutable Current-State Dimensions (`SCD1`)

- **Status:** Accepted
- **Context:** Merchant risk tiers and contractual interchange/clearing fees (`fee_bps`) change dynamically when compliance reviews complete (e.g., `M-104` upgraded from `LOW` `180 bps` to `HIGH_RISK` `295 bps` at `03:00 UTC`). Re-running a `dbt` settlement mart against an overwritten `SCD1` merchant table retroactively alters morning fee revenue by `+115 bps`, violating audit immutability.
- **Options Considered:**
  1. `SCD Type-1` overwrite on `dim_merchant` with daily CSV backups.
  2. Stamp merchant attributes onto payment events at producer origin (unavailable when risk CDC originates from an independent compliance domain).
  3. Build a `dbt` **SCD Type-2** dimension (`scd2_dim_merchant` with half-open `[valid_from, valid_to)` intervals) and join facts via `p.event_ts >= m.valid_from AND (p.event_ts < m.valid_to OR m.valid_to IS NULL)`.
- **Decision:** Option 3.
- **Consequences:**
  - (+) **100% deterministic historical replay:** Rebuilding marts 6 months later reproduces identical fee basis points (`180 bps` at `01:30 UTC` vs `295 bps` at `04:15 UTC`, verified in `S-11`).
  - (-) Range-inequality joins (`>=` and `<`) can trigger Cartesian skew on large tables unless paired with an equality predicate (`p.merchant_id = m.merchant_id`) and clustering on `(merchant_id, valid_from)`.

---

## ADR-006: `sqlglot` Multi-Dialect AST Transpilation + Dual AWS/Databricks Terraform Over Single-Cloud Lock-In

- **Status:** Accepted
- **Context:** Enterprise Data Platform teams frequently straddle AWS-native data lakes (`MSK` + `Glue` + `Athena`/`Snowflake`), `Databricks Unity Catalog` workspaces, and `BigQuery` analytics hubs. Hand-maintaining three copies of SQL marts leads to subtle date-math, type-cast, and `QUALIFY` / window-function drift.
- **Decision:** Author canonical ANSI/DuckDB-compatible SQL models in `dbt/` and compile/verify target ASTs for **`snowflake`**, **`databricks`**, and **`bigquery`** via `sqlglot` (`lakectl transpile --dialect all`), paired with modular Terraform under `infra/terraform/` covering both **AWS (`MSK` + `S3 Iceberg` + `Glue` + `KMS`)** and **Databricks (`Unity Catalog`)**.
- **Consequences:**
  - (+) **CI-enforced portability (`S-12`):** Any SQL construct that fails clean AST translation to `Snowflake`, `Databricks`, or `BigQuery` is caught in `< 2s` during local `pytest` / `lakectl eval` without provisioning cloud warehouses.
  - (-) Dialect-specific physical tuning (`CLUSTER BY`, `LIQUID CLUSTERING`, `PARTITION BY DATE(event_ts)`) is injected via thin per-target DDL wrappers rather than inline inside shared `SELECT` transformations.
