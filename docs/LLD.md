# Low-Level Design (LLD) — Streaming Payments Lakehouse & Data Contracts

> Physical schemas, contract rules, the `120 s` watermark state machine, the Iceberg-style metadata layout, the DuckDB marts, `sqlglot` output, and the reference infrastructure for **AegisPay Global Clearing** (`seed=42`). Sections 1-5 and the CLI table describe the code as it runs. The PySpark adapter, dbt models and Terraform (sections 3.3, 5.4 and 6) are reference code that the tests do not execute; each says exactly what it is.

---

## 1. Component & Module Topology

```mermaid
flowchart TD
    CLI["cli.py: lakectl<br/>(run | compact | time-travel | transpile | eval | inspect)"] --> EVL["evals.py<br/>execute_lakehouse_pipeline + 14 scenarios S-01..S-14"]
    EVL --> GEN["synth.py<br/>deterministic events, reference data"]
    EVL --> REG["contracts.py<br/>YAML contracts, SchemaRegistry, ContractGate"]
    REG --> PII["pii.py<br/>HMAC token, IP mask, redaction, PAN scan"]
    EVL --> BRK["broker.py<br/>in-memory partitioned log"]
    EVL --> WME["watermark.py<br/>WatermarkEngine"]
    EVL --> ICB["iceberg_store.py<br/>IcebergTable (Iceberg-style)"]
    EVL --> MRT["marts.py<br/>DuckDB marts + sqlglot transpile"]
    EVL --> REC["reconcile.py<br/>per-currency conservation"]
    EVL --> TEL["telemetry.py<br/>metrics.json"]
    CLI --> ICB
    CLI --> MRT

    SPK["adapters/spark_streaming.py<br/>(plan builder, test double only)"] -.-> WME
    DBT["dbt/ models<br/>(not executed, diverged)"] -.-> MRT
    TFI["infra/terraform/<br/>(CI validate only)"] -.-> ICB
```

`cli.py` calls `evals.execute_lakehouse_pipeline` for `run` and `eval`; `compact`, `time-travel` and `inspect` open the existing warehouse directly. The dashed arrows are conceptual relationships, not imports.

---

## 2. Producer Data Contracts & PCI Tokenization (`contracts/`, `contracts.py`, `pii.py`)

### 2.1 Contract format (YAML, `v1` -> `v2`)
Contracts are custom YAML (`contracts/payment_event.v1.yaml`, `v2`, `v3_breaking`), loaded by `load_contract` into `DataContract`/`FieldSpec`. They are not JSON Schema, Avro or Protobuf. Amounts are integer minor units. A contract carries a name, version, `compatibility` mode, `sla`, and a list of fields. Excerpt of `v2` (it adds two optional fields to `v1`):

```yaml
contract:
  name: payment_event
  version: 2
  compatibility: BACKWARD
  sla: { allowed_lateness_sec: 120, freshness_p99_sec: 60 }
  fields:
    - { name: payment_id,  type: string, required: true, non_empty: true, max_length: 64 }   # trimmed, upper-cased
    - { name: event_ts,    type: timestamp, required: true, min_ts: "2000-01-01T00:00:00Z",
        max_ts: "2100-01-01T00:00:00Z", max_future_skew_sec: 60, max_age_sec: 86400 }
    - { name: merchant_id, type: string, required: true, non_empty: true, max_length: 64 }
    - { name: card_pan,    type: string, required: true, pii: true, luhn: true, min_length: 12, max_length: 19 }
    - { name: amount_minor, type: int, required: true, min: 1, max: 10000000000 }
    - { name: currency,    type: string, required: true, enum: [AED, INR, EUR, GBP, USD, SGD] }
    - { name: corridor,    type: string, required: true, non_empty: true, max_length: 32 }
    - { name: status,      type: string, required: true, enum: [AUTHORIZED, CLEARED] }
    - { name: client_ip,   type: string, required: false, pii: true, format: ip }            # IPv4 or IPv6
    - { name: sca_3ds_status,    type: string, required: false, enum: [FRICTIONLESS, CHALLENGE] }   # new in v2
    - { name: device_risk_score, type: float,  required: false, min: 0.0, max: 1.0 }                # new in v2
```

### 2.2 `BACKWARD` compatibility as implemented
`SchemaRegistry.check_compatibility(old, new, mode)` returns violations; `register` raises if a new version violates its declared mode against the previous one. In `BACKWARD` mode it flags:

| Change | Result | Violation code |
|---|---|---|
| New optional field, or a required field with a default (`v1 -> v2`) | allowed (`S-01`) | none |
| New required field without a default | rejected | `REQUIRED_FIELD_ADDED` |
| Any old field removed or renamed (this check is stricter than Avro's `BACKWARD`) | rejected (`S-02`) | `FIELD_REMOVED` |
| Type changed (only `int -> float` widening is allowed) | rejected | `TYPE_CHANGED` |
| Optional field promoted to required without a default | rejected | `NULLABILITY_NARROWED` |
| Enum symbols removed | rejected | `ENUM_NARROWED` |

The `v3_breaking` fixture renames `amount_minor` to `amount_cents`, drops `corridor` and drops `client_ip`: four violations (`S-02` asserts that `amount_minor`, `corridor` and `amount_cents` appear). `FORWARD` and `FULL` modes are also implemented.

### 2.3 `ContractGate` error codes
`ContractGate.validate(event, contract, now=ingest_clock)` returns the normalized event or quarantines a redacted `DLQRecord` with one of: `INVALID_PAYLOAD`, `MISSING_REQUIRED_FIELD`, `INVALID_TYPE`, `INVALID_TIMESTAMP`, `EVENT_TS_OUT_OF_RANGE`, `EVENT_TS_IMPLAUSIBLE`, `INVALID_CURRENCY`, `INVALID_ENUM`, `VALUE_OUT_OF_RANGE`, `EMPTY_IDENTIFIER`, `STRING_LENGTH_VIOLATION`, `INVALID_FORMAT` (a field does not fit its strict format, or holds non-ASCII after normalisation), `UNKNOWN_FIELD` (a field not declared in the contract), `PAN_LUHN_FAIL` (Luhn is a contract rule on `luhn: true` fields), `INVALID_PAN_FORMAT`, `PAN_LIKE_VALUE`, `INVALID_IP` (IPv4 and IPv6 accepted) and `PAYLOAD_TOO_DEEP` / `PAYLOAD_TOO_LARGE` (depth > 8, > 2,000 nodes or > 64 KiB, checked iteratively before anything else) and `PROCESSING_ERROR` (an unexpected exception for one event, recorded as a redacted DLQ entry without aborting the run). `payment_id` is stripped and upper-cased. Every string is length-capped (256 characters) before any normalisation or regex, then NFKC-normalised with invisible format characters removed. A rejected value is never stored: the DLQ keeps the field name and length (`<withheld n>`) and keeps other fields only if they fit their format.

**Identifier formats.** `payment_id`: 1-3 hyphen-separated upper-case alphanumeric segments, at most 32 characters, at most 8 consecutive digits (e.g. `PAY-000123`); `merchant_id`: 1-4 letters, a hyphen, up to 8 digits (`M-001`); `corridor`: two upper-case codes joined by a hyphen (`EU-SEPA`); and the three together hold at most 12 digits. A card number cannot fit these, which is the structural defence. `PAN_LIKE_VALUE` remains as a second layer for any string field without a format: the digit projection of the NFKC-normalised string (all separators and letters removed, Unicode digits mapped, base64 and hex decodings tried) is tested for Luhn-valid windows of 13-19 digits in linear time. This is a heuristic; it is not applied to timestamps or enums, which are parsed or matched exactly.

### 2.4 Tokenization boundary (producer edge, before the broker)
`_publish_through_edge` in `evals.py` runs, per raw event:
1. `ContractGate.validate` (v1 before the schema-v2 cutover index, v2 after), with the simulated processing clock as `now` (a bounded, monotone schedule that is never read from a record or event field; inject `clock=` to replace it).
2. `sanitize_payment_event`: `card_pan` becomes `card_token = "tok_" + HMAC-SHA256(key, pan)[:32 hex]` (128 bits); `client_ip` becomes `client_ip_subnet` (`/24` for IPv4, `/48` for IPv6). No last-4 is retained.
3. `LocalPartitionedBroker.publish` appends the PAN-free record, keyed by `merchant_id`. `publish` raises if the event still contains `card_pan`.

The key is `LAKECTL_PAN_KEY` (at least 16 characters). Without it a random per-process key is generated and every output says `pan_key=ephemeral-demo`; such a run cannot be resumed from a new process. There is no built-in default key. DLQ payloads go through `redact_payload`, which allow-lists the contract fields only: the card number is tokenized, strings are PAN-scrubbed and truncated, numbers beyond the contract range become `[REDACTED_NUMBER]`, bytes and containers become `<bytes n>` / `<dict n>` / `<list n>`, and unknown fields appear only as their key names with a length marker under `_unknown_fields`. Amounts within range are kept so quarantined money stays reconcilable. Keys with fewer than 8 distinct characters are rejected and the key never appears in a `repr`.

`S-07` is a heuristic scan of 17 sinks (in-memory sinks, plus file and directory names, the decoded values of Parquet and DuckDB text columns and catalog names, JSON/JSONL as text and structure, and a strict raw-byte pass) and asserts no PAN or `card_pan` key; compressed or unreadable files are reported as unscannable and fail it; that no `card_pan` column exists, and that every stored token matches `tok_[0-9a-f]{32}`.

---

## 3. Watermark Engine & Spark Adapter

### 3.1 Per-event processing sequence

```mermaid
sequenceDiagram
    participant S as Synthetic source (raw PAN)
    participant G as ContractGate
    participant T as sanitize (HMAC token)
    participant K as In-memory log
    participant W as WatermarkEngine (120 s)
    participant L as Silver (Iceberg-style)
    participant Q as quarantine/*.jsonl

    S->>G: raw event
    alt contract breach or exception
        G->>Q: contract DLQ (PAN-redacted)
    else valid
        G->>T: normalized event
        T->>K: PAN-free record, key = merchant_id
        K->>W: poll (merged by global sequence)
        alt payment_id in ledger, same fingerprint
            W-->>W: DUPLICATE_REPLAY (dropped, counted)
        else payment_id in ledger, different payload
            W->>Q: DUPLICATE_CONFLICT
        else event_ts more than 3600 s ahead of max (jump guard)
            W->>Q: WATERMARK_OUTLIER (resync is opt-in)
        else event_ts more than 120 s behind max(event_ts)
            W->>Q: LATE_BEYOND_WATERMARK
        else on time or within 120 s
            W->>W: add to 1m tumbling + 5m sliding buckets
            W->>L: row in this micro-batch
        end
    end
    Note over L: 6 micro-batches, one append snapshot each,<br/>run id + batch index written in the same commit
```

Seal and evict happen when the maximum advances: windows with `end <= W` are sealed with a state digest, and ledger entries and closed windows older than `max_event_ts - dedup_horizon_sec` are dropped (`dedup_horizon_sec` defaults to `120 + 3600`). Sealed windows are not emitted anywhere; they are kept to prove immutability (`verify_closed_windows_immutable`). `WatermarkEngine.state_size()` reports ledger, window and digest counts.

The broker's `poll` merges the four partitions by global publish sequence, so a consumer sees events in publish order and per-key ordering across partitions is not separately exercised.

### 3.2 Engine parameters and outcomes
`WatermarkEngine(allowed_lateness_sec=120, window_sec=60, slide_sec=60, sliding_window_sec=300, dedup_horizon_sec=None -> 3720, max_watermark_jump_sec=3600, outlier_resync_after=None (opt-in), clock=wall clock, max_future_skew_sec=60)`; `process_event(event, now=None)` takes the reference time (the pipeline passes the simulated processing-clock time) and `register_committed` feeds the committed-id index. (`allowed_lateness_sec` is the constructor's name for the watermark delay: this is bounded out-of-orderness, not Beam-style allowed lateness.) Outcomes: `ACCEPTED`, `DUPLICATE_REPLAY`, `DUPLICATE_CONFLICT`, `LATE_STRAGGLER`, `WATERMARK_OUTLIER`. Dedup compares `payload_fingerprint` (SHA-256 of the canonical sanitized payload, `None` optionals ignored).

### 3.3 PySpark Structured Streaming adapter (`adapters/spark_streaming.py`): test double only
`build_streaming_pipeline(spark, config)` builds, but has never executed on a cluster, this plan: Kafka source -> `from_json` -> SQL contract predicate (non-null ids, `card_pan` length 12-19, `amount_minor` in `[1, 1e10]`, currency and status lists; no Luhn, timestamp-plausibility or conflict checks) -> `card_token = "tok_" + substring(sha2(concat(key, card_pan), 256), 1, 32)` (plain SHA-256 of key and PAN, not HMAC) -> `withWatermark("event_ts", "2 minutes")` -> `dropDuplicates(["payment_id", "event_ts"])`:

```python
sanitized_df = (
    parsed_df.filter(contract_sql)
    .withColumn("card_token", token_expr)
    .drop("card_pan", "client_ip", "raw_json")
    .withWatermark("event_ts", cfg.watermark_delay)
    .dropDuplicates(["payment_id", "event_ts"])
)
```

Silver, DLQ (contract breaches only, PAN regex-redacted) and a 5-minute/1-minute-slide velocity aggregate are written with plain `writeStream.format("iceberg").outputMode("append")` to three tables. There is no `foreachBatch` and no `MERGE`, and events behind the watermark are dropped by Spark rather than quarantined. The unit test drives it with a fake session and an expression shim; `pyspark` is an optional extra (`.[spark]`). It is not behaviour-equivalent to the Python engine.

---

## 4. Silver Storage: Iceberg-style Metadata, Evolution & Compaction

### 4.1 Silver schema (`silver_payments`)
| `field_id` | Column | Type | Required | Schema |
|---|---|---|---|---|
| 1 | `payment_id` | string | yes | 0 |
| 2 | `event_ts` | string (ISO-8601 UTC) | yes | 0 |
| 3 | `merchant_id` | string | yes | 0 |
| 4 | `card_token` | string | yes | 0 |
| 5 | `amount_minor` | long | yes | 0 |
| 6 | `currency` | string | yes | 0 |
| 7 | `corridor` | string | yes | 0 |
| 8 | `status` | string | yes | 0 |
| 9 | `client_ip_subnet` | string | no | 0 |
| 10 | `sca_3ds_status` | string | no | 1 (added by `evolve_schema_v2`) |
| 11 | `device_risk_score` | double | no | 1 (added by `evolve_schema_v2`) |

The table has an empty partition spec and an empty sort order; compression is `zstd`. Parquet files from schema 0 are read and padded with `NULL` columns by **name** (`_align_table_to_schema`); the ids are recorded in metadata but reads are not driven by them, and column renames are unsupported.

### 4.2 On-disk layout and commit protocol
```text
<warehouse>/silver_payments/
  data/      part-<seq>-<uuid>.parquet  (micro-batch appends), compact-000-<seq>-<uuid>.parquet
  metadata/  v1.metadata.json ... vN.metadata.json, version-hint.text,
             snap-s<seq>-<uuid>-manifest.json   (one JSON file per snapshot listing every active data file)
```
A commit writes the Parquet file and the manifest, then creates `v{N+1}.metadata.json`. The file is written to a temp name, fsynced and hard-linked into place; if the target exists and is a valid metadata file another writer committed first and `CommitConflictError` is raised, while a truncated leftover is moved aside as an aborted commit and the commit retried. On open the highest valid metadata file wins and the version hint is repaired. Each metadata file stores the SHA-256 of the previous one (`MetadataIntegrityError`), and every data file entry stores a SHA-256 (`DataFileIntegrityError`). If the version hint names a newer version than any valid metadata file, opening the table raises `RollbackDetectedError` (CLI: `--accept-rollback` to proceed, with a loud warning); a truncated head newer than the hint is just an aborted commit. There is no signing. The snapshot entry stores `manifest-sha256`, verified on every read (`ManifestIntegrityError`). The snapshot summary can carry extra keys; the pipeline stores `lakectl.run`, `lakectl.batch` and `lakectl.offsets` there, in the same metadata write as the data (`commit_markers`). Table names must match `[A-Za-z][A-Za-z0-9_]{0,62}`.

### 4.3 Snapshot lineage for the standard run (5,000 events, 6 batches)
1. Snapshots 1-3: `append`, `schema-id 0`; micro-batches of 784, 764 and 763 rows (cumulative `784`, `1548`, `2311`).
2. Before the first schema-v2 batch the table calls `evolve_schema_v2()`: a new metadata version with schema 1 (ids 10 and 11) and no data rewrite.
3. Snapshots 4-6: `append`, `schema-id 1`; cumulative `3066`, `3836`, `4600` rows.
4. `lakectl compact`: snapshot 7, `operation = replace`, `6 -> 1` files, 4,600 rows and the same minor-unit sum. Snapshots 1-6 stay readable. There is no snapshot expiry.

Total metadata versions after run + compact: 9. Snapshot ids are `timestamp_ms * 1000 + sequence` (run-specific); list them with `lakectl time-travel --warehouse <dir>`. `upsert_merge` (a copy-on-write overwrite keyed on `payment_id`) exists and is unit-tested but the pipeline does not use it.

---

## 5. Gold Marts (DuckDB) & Multi-Dialect `sqlglot`

### 5.1 Models
`marts.build_gold_marts` loads the Silver snapshot, the merchant change log and the FX table into DuckDB (`SET TimeZone = 'UTC'`) and creates five tables from `CANONICAL_MART_MODELS`:

| Model | Grain / content | Rows (standard run) |
|---|---|---|
| `dim_merchant_scd2` | one row per merchant version, `valid_from`/`valid_to` from `LEAD`, `is_current` | 52 |
| `int_payments_pit_enriched` | Silver payment + merchant version valid at `event_ts` + FX valid on the date | 4,600 |
| `fct_clearing_settlements` | `CLEARED` payments, de-duplicated with `ROW_NUMBER() ... rn = 1` | 3,613 |
| `fct_fraud_velocity_1m` | per minute x card token x merchant x risk tier x currency, with `high_velocity_flag` | 4,600 |
| `mart_psd3_liquidity_exposure` | per date x corridor x currency x risk tier | 306 |

### 5.2 Valid-time point-in-time join (as implemented)
```sql
-- int_payments_pit_enriched (DuckDB; excerpt)
SELECT
    p.payment_id, CAST(p.event_ts AS TIMESTAMPTZ) AS event_ts, p.merchant_id,
    COALESCE(d.risk_tier, 'UNATTRIBUTED') AS risk_tier,
    COALESCE(d.mdr_bps, 0) AS mdr_bps,
    (CAST(p.amount_minor AS BIGINT) * COALESCE(d.mdr_bps, 0) + 5000) // 10000                AS mdr_fee_minor,
    (CAST(p.amount_minor AS BIGINT) * f.rate_to_usd_micros + 500000) // 1000000             AS amount_usd_minor,
    (CAST(p.amount_minor AS BIGINT) * f.rate_to_eur_micros + 500000) // 1000000             AS amount_eur_minor,
    CASE WHEN d.merchant_sk IS NULL THEN 'UNATTRIBUTED' ELSE 'ATTRIBUTED' END               AS attribution_status
FROM silver_payments AS p
LEFT JOIN dim_merchant_scd2 AS d
    ON p.merchant_id = d.merchant_id
   AND CAST(p.event_ts AS TIMESTAMPTZ) >= d.valid_from
   AND (CAST(p.event_ts AS TIMESTAMPTZ) < d.valid_to OR d.valid_to IS NULL)
LEFT JOIN fx_rates AS f
    ON p.currency = f.currency
   AND CAST(CAST(p.event_ts AS TIMESTAMPTZ) AS DATE) >= f.valid_from
   AND (CAST(CAST(p.event_ts AS TIMESTAMPTZ) AS DATE) < f.valid_to OR f.valid_to IS NULL)
```
The dimension is valid-time only (no recorded-at column), so it is not bitemporal. Duplicate `(merchant_id, effective_ts)` change rows are resolved deterministically. FX rates are converted to integer micro-rates and a duplicate rate for one currency/day is rejected. Columns are named `amount_usd_minor`, `amount_eur_minor`, `window_amount_usd_minor` and `settled_exposure_usd_minor` / `settled_exposure_eur_minor`.

### 5.3 Transpile output (`lakectl transpile --dialect all`)
`transpile_models` runs `sqlglot.transpile(sql, read="duckdb", write=<dialect>)` for each of the five models and then `sqlglot.parse_one(output, read=<dialect>)`; `ast_valid` means the output parsed. Observed differences:

| DuckDB construct | Snowflake | Databricks | BigQuery |
|---|---|---|---|
| `CAST(x AS BIGINT)` | `BIGINT` | `BIGINT` | `INT64` |
| `CAST(x AS TIMESTAMPTZ)` | `TIMESTAMPTZ` | `TIMESTAMP` | `TIMESTAMP` |
| `DATE_TRUNC('minute', ts)` | `DATE_TRUNC('MINUTE', ts)` | `DATE_TRUNC('MINUTE', ts)` | `TIMESTAMP_TRUNC(ts, MINUTE)` |
| `INTERVAL '1 minute'` | `INTERVAL '1 MINUTE'` | `INTERVAL '1' MINUTE` | `INTERVAL '1' MINUTE` |
| integer division `a // b` | `CAST(TRUNC(a / b) AS BIGINT)` | `a DIV b` | `DIV(a, b)` |

Options: `--model <name>` for one model and `--output-dir <dir>` to write `<dir>/<dialect>/<model>.sql`. The SQL is never run on Snowflake, Databricks or BigQuery.

### 5.4 The dbt models are a separate, diverged implementation
`dbt/` (staging, an ephemeral intermediate model, marts, an SCD2 `snapshot`, two singular tests) targets DuckDB via `dbt-duckdb` but is not run by any test or CI step. It reads sources (`aegispay_silver.cleared_payments`, `merchants_changelog`, `fx_rates_ticks`) with columns `lakectl` does not produce (`event_id`, `payer_account_hash`, `fraud_score`, `settlement_currency`), computes fees with float division and `round`, `INNER JOIN`s an as-of FX rate, matches FX on currency only, and adds a reserve holdback and a `dim_corridor` model. The marts that the tests verify are the DuckDB models above; no parity between the two is claimed.

---

## 6. Reference Infrastructure & CLI Specification

### 6.1 Terraform modules (CI: `terraform fmt -check`, `init -backend=false`, `validate`; never planned or applied)
- **`infra/terraform/aws_iceberg_lakehouse/`:** a customer-managed KMS key with rotation and a conditioned key policy; Bronze/Silver/Gold S3 buckets (versioned, SSE-KMS, public access blocked, lifecycle rules); an **MSK Serverless** cluster with IAM authentication; a Glue database with two table definitions marked `ICEBERG` in their parameters (`bronze_payments_raw`, `silver_cleared_payments`; Hive-serde storage descriptors with no `open_table_format_input`, so they are not real Iceberg registrations; no partition keys); an Athena engine-v3 workgroup with KMS-encrypted results and a bytes-scanned cutoff; and IAM roles `stream_ingestor` and `dbt_analytics_runner`.
- **`infra/terraform/databricks_unity_catalog/`:** a storage credential and external location, catalog `aegispay_prod` with `bronze`/`silver`/`gold` schemas, catalog grants, a **Delta** table `silver.cleared_payments` with Liquid Clustering on `(corridor, status)` and deletion vectors enabled, a SQL query that registers a row filter and a PAN column mask, and a job that runs a `spark_python_task` whose script path is a variable (no such script ships in this repo).
- The Terraform table shapes (for example `event_id`, `payer_account_hash`, `fx_quote_id`) do not match the `lakectl` Silver schema in section 4.1.

### 6.2 `orchestration/airflow_dag.py`
A reference 15-minute DAG: validate contracts -> compact Silver -> dbt snapshot and marts + `lakectl transpile --dialect all` -> `dbt test` + `lakectl eval` -> a lineage task. Not run or tested. The `lakectl run` and `compact` commands need `LAKEHOUSE_DATA_DIR` and a fixed `LAKECTL_PAN_KEY`; the `dbt` tasks assume the source tables in section 5.4; the DLQ audit and the snapshot-retention check are `echo` placeholders; the lineage task logs a dict and does not call an OpenLineage backend.

### 6.3 `lakectl` CLI
| Command | Purpose | Exit code |
|---|---|---|
| `lakectl run --events 5000 --seed 42 --batches 6 --warehouse <dir>` | Generate events, edge gate + tokenize, publish, watermark engine, Silver appends, Gold marts, reconciliation, telemetry, quarantine files | `0` if reconciliation passes (0 cent drift, 0 duplicate settlements, late share <= 5%), `1` otherwise, `2` on operational errors |
| `lakectl compact --warehouse <dir> [--table silver_payments] [--target-files 1]` | Rewrite active files into the target count as a `replace` snapshot, asserting rows and minor-unit sum are unchanged | `0` |
| `lakectl time-travel --warehouse <dir> [--snapshot-id <id>]` | List snapshots, or read the table as of one | `0` |
| `lakectl transpile [--dialect\|--dialects snowflake databricks bigquery all] [--model <name>] [--output-dir <dir>]` | Transpile the five DuckDB models and re-parse | `0` |
| `lakectl eval [--events N] [--seed N] [--warehouse <dir>] [--json]` | Run `S-01`..`S-14` and print the summary line | `0` iff `14/14` pass |
| `lakectl inspect --warehouse <dir>` | Print Silver metadata version, snapshot and file counts, mart row counts and `sla_healthy` | `0` |

`--warehouse` defaults to `$LAKEHOUSE_DATA_DIR`. A run writes `silver_payments/`, `gold_marts.duckdb`, `quarantine/{contract,late,conflict,outlier}_dlq.jsonl`, `telemetry/metrics.json` and `run_manifest.json`. Re-running the same dataset, seed, batch count and PAN key in an existing warehouse resumes (all batches skip); a different run or key is refused with exit code `2`.
