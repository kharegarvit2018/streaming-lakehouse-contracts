# Low-Level Design (LLD) — Streaming Payments Lakehouse & Data Contracts

> Detailed physical schemas, contract compatibility rules, `120s` watermark state-machine semantics, Apache Iceberg v2 metadata lineage, bitemporal `dbt` SQL, `sqlglot` dialect mappings, and AWS/Databricks Terraform specifications for **AegisPay Global Clearing** (`seed=42`).

---

## 1. Component & Module Topology

```mermaid
flowchart TD
    CLI["lakectl CLI<br/>(run | compact | transpile | eval)"] --> GEN["generator / chaos seed=42<br/>(ISO 20022 + Card + Merchant CDC)"]
    CLI --> REG["contracts &amp; registry gate<br/>(v1/v2 BACKWARD + Luhn + HMAC PAN)"]
    CLI --> WME["watermark_engine.py<br/>(W(t)=max(ts)-120s, dedup, 1m/5m windows)"]
    CLI --> ICB["iceberg_store.py<br/>(Snap 1..3, field_id evolution, bin-pack)"]
    CLI --> TRN["transpiler.py (sqlglot)<br/>(Snowflake | Databricks | BigQuery)"]
    CLI --> EVL["evals.py<br/>(12 Chaos Scenarios S-01..S-12)"]

    SPK["adapters/pyspark_streaming.py<br/>(withWatermark + foreachBatch MERGE)"] -.-> WME
    KFK["adapters/kafka_redpanda.py<br/>(Topic producer / consumer)"] -.-> REG
    DBT["dbt/ models &amp; snapshots<br/>(scd2_dim_merchant + fct_settlement_pit)"] --> TRN
    TFI["infra/terraform/<br/>(aws/ MSK+S3+Glue | databricks/ UC)"] -.-> ICB
```

---

## 2. Producer Data Contracts & PCI Tokenization (`contracts/`)

### 2.1 Payment Clearing Event Contract (`v1` -> `v2`)
All monetary columns use **signed 64-bit integer minor units** (`amount_minor`) paired with explicit ISO-4217 3-letter currency codes (`USD`, `EUR`, `GBP`, `SGD`, `AED`, `INR`).

```json
{
  "$id": "https://aegispay.example/contracts/payment_event.v2.json",
  "compatibility": "BACKWARD",
  "required": [
    "payment_id", "schema_version", "event_ts", "ingest_ts",
    "merchant_id", "rail", "currency", "amount_minor", "status"
  ],
  "properties": {
    "payment_id":          { "type": "string",  "pattern": "^PAY-[0-9A-Z]{10,}$" },
    "schema_version":      { "type": "integer", "enum": [1, 2] },
    "event_ts":            { "type": "string",  "format": "date-time" },
    "ingest_ts":           { "type": "string",  "format": "date-time" },
    "merchant_id":         { "type": "string",  "pattern": "^M-[0-9]{3,6}$" },
    "rail":                { "type": "string",  "enum": ["ISO20022_PACS008", "CARD_ISO8583"] },
    "pan_raw":             { "type": ["string", "null"], "description": "Stripped at Zone 2 ingress; never persisted" },
    "currency":            { "type": "string",  "enum": ["USD", "EUR", "GBP", "SGD", "AED", "INR"] },
    "amount_minor":        { "type": "integer", "minimum": 1 },
    "status":              { "type": "string",  "enum": ["AUTHORIZED", "CAPTURED", "CLEARED"] },
    "fx_quote_id":         { "type": ["string", "null"], "default": null, "since_version": 2 },
    "regulatory_corridor": { "type": ["string", "null"], "default": null, "since_version": 2 }
  }
}
```

### 2.2 `BACKWARD` Compatibility Matrix Enforced in CI
| Schema Change Candidate | Allowed Under `BACKWARD`? | Reason |
|---|---|---|
| Add optional nullable field (`fx_quote_id`, default `null`) | **ALLOWED (`S-01`)** | Existing `v2` reader cleanly deserializes historical `v1` payloads using `null` default |
| Add new required field without default | **REJECTED (`S-02`)** | Historical `v1` events lack the field and would fail deserialization |
| Remove required field (`amount_minor`) or rename without alias | **REJECTED (`S-02`)** | Breaks downstream projection and conservation invariant |
| Narrow or mutate primitive type (`currency: string -> integer`) | **REJECTED (`S-02`)** | Binary/JSON type mismatch corrupts Parquet column readers |

### 2.3 Keyed HMAC-SHA256 PAN Tokenization Boundary
When `rail == 'CARD_ISO8583'`, incoming events carry `pan_raw` (Luhn-valid synthetic 16-digit card number). At the Zone 2 gate:
1. Validate Luhn check-digit; if invalid, quarantine with `SCHEMA_CONTRACT_VIOLATION`.
2. Compute `pan_token = "tok_" + hmac.new(kms_pepper_bytes, pan_raw.encode("utf-8"), hashlib.sha256).hexdigest()[:24]` and retain `pan_last4 = pan_raw[-4:]` only if policy allows; **delete `pan_raw` in memory** before writing to `bronze.raw_events`.
3. `S-04` scans every persisted Bronze/Silver record and JSONL log line for `\b(?:\d[ -]*?){13,19}\b` Luhn matches and asserts `0` hits.

---

## 3. Stateful `120s` Watermark Engine & PySpark Adapter

### 3.1 Deterministic Event-Time Processing Sequence

```mermaid
sequenceDiagram
    participant K as Redpanda / Replay Stream
    participant G as Contract Gate + Tokenizer
    participant W as Watermark Engine (120s)
    participant S as Iceberg v2 Silver
    participant Q as bronze.dlq_quarantine

    K->>G: Raw Event e (payment_id, event_ts, pan_raw)
    alt Invalid Schema / Bad Currency / Bad Luhn
        G->>Q: Append (reason='SCHEMA_CONTRACT_VIOLATION')
    else Conformant Payload
        G->>W: Tokenized Event (pan_raw stripped -> pan_token)
        W->>W: max_ts = max(max_ts, e.event_ts); W(t) = max_ts - 120s
        alt payment_id in seen_ids
            W-->>W: Drop duplicate replay (dup_replays_dropped += 1)
        else e.event_ts < W(t)
            W->>Q: Append (reason='LATE_BEYOND_WATERMARK', lag_sec)
        else e.event_ts >= W(t)
            W->>W: Assign true historical 1m window [floor_1m(event_ts), +60s)
            W->>W: Close & emit any window where window_end <= W(t)
            W->>S: Atomic Iceberg Commit (cleared_payments + window_1m_settlements)
        end
    end
```

### 3.2 Production `PySpark Structured Streaming` Adapter (`adapters/pyspark_streaming.py`)
In distributed Spark execution on Amazon EMR Serverless or Databricks, the exact same semantics map to stateful watermark deduplication plus idempotent Iceberg `MERGE INTO`:

```python
deduped_stream = (
    bronze_tokenized_df
    .withWatermark("event_ts", "120 seconds")
    .dropDuplicates(["payment_id", "event_ts"])
)

def upsert_to_iceberg(micro_batch_df, batch_id: int) -> None:
    micro_batch_df.createOrReplaceTempView("incoming_batch")
    micro_batch_df.sparkSession.sql("""
        MERGE INTO catalog.silver.cleared_payments AS target
        USING incoming_batch AS source
        ON target.payment_id = source.payment_id
        WHEN NOT MATCHED THEN INSERT *
    """)
```

---

## 4. Apache Iceberg v2 Metadata, Schema Evolution & Bin-Pack Compaction

### 4.1 Column `field_id` Assignment (`silver.cleared_payments`)
| `field_id` | Column Name | Iceberg Type | Introduced In | Partition / Sort Role |
|---|---|---|---|---|
| `1` | `payment_id` | `string` (required) | `v1` (`snap_1`) | Equality `MERGE` identifier |
| `2` | `event_ts` | `timestamptz` (required) | `v1` (`snap_1`) | Hidden partition `days(event_ts)` |
| `3` | `merchant_id` | `string` (required) | `v1` (`snap_1`) | Hidden partition `bucket(16, merchant_id)` |
| `4` | `rail` | `string` (required) | `v1` (`snap_1`) | Sort key #2 |
| `5` | `pan_token` | `string` (optional) | `v1` (`snap_1`) | Tokenized card identifier |
| `6` | `currency` | `string` (required) | `v1` (`snap_1`) | Conservation grouping key |
| `7` | `amount_minor` | `long` (required) | `v1` (`snap_1`) | Exact minor-unit notional |
| `14` | `fx_quote_id` | `string` (optional) | `v2` (`snap_2`) | Metadata-only additive evolution |
| `15` | `regulatory_corridor` | `string` (optional) | `v2` (`snap_2`) | Metadata-only additive evolution |

### 4.2 Snapshot Lineage Across Evolution & Compaction
1. **`snap_1` (`operation = append`, `schema_id = 1`):** Commits initial `v1` micro-batch data files (`part-00001..00016.parquet`).
2. **`snap_2` (`operation = append`, `schema_id = 2`, `parent = snap_1`):** Evolves table metadata to `schema_id = 2` (`field_id` `14`, `15`) in `O(1)` metadata time and appends `v2` micro-batches (`part-00017..00024.parquet`). Zero `v1` files are rewritten.
3. **`snap_3` (`operation = replace`, `schema_id = 2`, `parent = snap_2`):** `lakectl compact` groups small data files by `days(event_ts)` partition and bin-packs `24` micro-files into `3` sorted target files while keeping `snap_1` and `snap_2` manifest pointers intact for `VERSION AS OF` time-travel queries (`S-09`, `S-10`).

---

## 5. Bitemporal `dbt` SCD Type-2 SQL & Multi-Dialect `sqlglot` Parity

### 5.1 Merchant SCD Type-2 Snapshot (`dbt/snapshots/scd2_dim_merchant.sql`)
 Merchant risk CDC events (`merchant_id`, `risk_tier`, `fee_bps`, `updated_at`) build non-overlapping half-open intervals `[valid_from, valid_to)`:

```sql
-- Canonical Point-in-Time Settlement Attribution (dbt/models/marts/fct_merchant_settlement_pit.sql)
SELECT
    p.payment_id,
    p.event_ts,
    p.merchant_id,
    p.currency,
    p.amount_minor,
    m.risk_tier                                        AS merchant_risk_tier_at_clearing,
    m.fee_bps                                          AS fee_bps_at_clearing,
    CAST((p.amount_minor * m.fee_bps + 5000) / 10000 AS BIGINT) AS clearing_fee_minor,
    p.amount_minor - CAST((p.amount_minor * m.fee_bps + 5000) / 10000 AS BIGINT) AS net_merchant_payout_minor,
    COALESCE(p.regulatory_corridor, 'DOMESTIC')        AS regulatory_corridor
FROM silver_cleared_payments AS p
INNER JOIN scd2_dim_merchant AS m
    ON p.merchant_id = m.merchant_id
   AND p.event_ts >= m.valid_from
   AND (p.event_ts < m.valid_to OR m.valid_to IS NULL)
```

### 5.2 Dialect AST Transpilation Matrix (`lakectl transpile --dialect all`)
| Canonical Construct | Snowflake Output | Databricks SparkSQL Output | Google BigQuery Output |
|---|---|---|---|
| `CAST(x AS BIGINT)` | `CAST(x AS BIGINT)` | `CAST(x AS BIGINT)` | `CAST(x AS INT64)` |
| `CAST(ts AS TIMESTAMP)` | `CAST(ts AS TIMESTAMP_NTZ)` / `TIMESTAMPTZ` | `CAST(ts AS TIMESTAMP)` | `CAST(ts AS TIMESTAMP)` |
| Minute bucket truncation | `DATE_TRUNC('MINUTE', event_ts)` | `DATE_TRUNC('MINUTE', event_ts)` | `TIMESTAMP_TRUNC(event_ts, MINUTE)` |
| Safe type coercion | `TRY_CAST(col AS BIGINT)` | `TRY_CAST(col AS BIGINT)` | `SAFE_CAST(col AS INT64)` |

---

## 6. Infrastructure-as-Code (`infra/terraform/`) & CLI Specification

### 6.1 Dual-Cloud Terraform Modules
- **AWS Module (`infra/terraform/aws/`):**
  - `aws_kms_key.lakehouse` — Customer-managed CMK with automatic annual key rotation for S3 Parquet, MSK volumes, and Glue catalog encryption.
  - `aws_msk_cluster.payments` — 3-AZ Kafka cluster with TLS 1.3 in-transit encryption and IAM SASL/SCRAM authentication.
  - `aws_s3_bucket.lakehouse` — Versioning-enabled, public-access-blocked Iceberg storage bucket (`bronze/`, `silver/`, `gold/`) with lifecycle abort for incomplete multipart uploads.
  - `aws_glue_catalog_database` + Iceberg v2 table definitions + least-privilege `aws_iam_role` policies separating **Ingest Writer** (Bronze/Silver write, KMS encrypt) from **Analytics Reader** (Silver/Gold read-only).
- **Databricks Module (`infra/terraform/databricks/`):**
  - `databricks_storage_credential` & `databricks_external_location` binding S3 lakehouse prefixes via IAM role trust.
  - `databricks_catalog` (`aegispay_prod`) + `bronze`, `silver`, `gold` schemas under **Unity Catalog** with Managed Iceberg / Delta `UniForm` (`delta.universalFormat.enabledFormats = 'iceberg'`) and **Liquid Clustering** on `(merchant_id, event_ts)`.

### 6.2 `lakectl` CLI Contract
| Command | Purpose | Exit Code |
|---|---|---|
| `lakectl run --events 5000 --seed 42` | Runs deterministic end-to-end stream -> contract gate -> `120s` watermark -> Iceberg v2 Bronze/Silver -> `dbt` PIT marts | `0` on `cent_drift == 0`, `1` on invariant breach |
| `lakectl compact` | Executes bin-pack small-file compaction (`snap_3`) and verifies row/sum conservation + `snap_1` time-travel | `0` on exact conservation |
| `lakectl transpile --dialect [snowflake\|databricks\|bigquery\|all]` | Parses SQL models via `sqlglot` AST and emits verified target warehouse SQL | `0` when all dialects parse & round-trip cleanly |
| `lakectl eval` | Runs all 12 chaos scenarios (`S-01`..`S-12`) and prints CI summary line | `0` iff `12/12 PASS` |
