# High-Level Design (HLD) — Streaming Payments Lakehouse & Data Contracts

> **Scope & Synthetic Data Notice:** Reference Staff-grade streaming lakehouse architecture for regulated multi-currency payment clearing. Every payment, card token, merchant risk transition, and FX corridor belongs to a deterministic synthetic institution (**"AegisPay Global Clearing"**, `seed=42`, 6 ISO-4217 currencies). Zero employer or client code, schemas, or data are used.

---

## 1. Problem Statement & Platform Engineering Axioms

Enterprise payment and financial telemetry platforms rarely fail inside isolated batch transformations; they fail at the **seams between distributed systems**. Four structural failure modes dominate production incidents:

1. **Silent Schema & PII Drift at Ingress:** Upstream microservices deploy renamed fields or emit unmasked 16-digit card PANs into Kafka topics, either crashing downstream Spark consumers at 02:00 UTC or contaminating immutable Bronze object storage with PCI-regulated data.
2. **At-Least-Once Replay & Out-of-Order Skew:** Network retries replay `3%–8%` duplicate messages while cross-region packets arrive up to two minutes late. Grouping by processing wall-clock misstates regulatory settlement cutoffs, while naive append-only sinks double-count settled notional.
3. **Lakehouse Small-File & Mutation Hazards:** Streaming micro-batches generate thousands of `40 KB` Parquet fragments per hour, degrading query planning by `10x–30x`, while uncoordinated compactions or schema alters corrupt concurrent readers on raw Hive-partitioned object stores.
4. **Retroactive Dimensional Corruption (`SCD1` Trap):** Joining historical transactions against a mutable `dim_merchant` table applies *today's* upgraded risk tier (`HIGH_RISK`, `295 bps`) to *earlier* settlements executed when the merchant stood at `LOW` (`180 bps`), breaking audit reproducibility.

### Three Non-Negotiable Platform Axioms
- **Axiom 1 — Shift-Left Contracts & Zero Raw PAN Persistence:** Every event is validated against a `BACKWARD`-compatible contract and HMAC-tokenized *before* touching durable Lakehouse storage; invalid payloads land in a typed DLQ, never on the floor.
- **Axiom 2 — Event-Time Determinism & Integer Conservation:** Windowing is governed strictly by event-time watermarks (`W(t) = max(event_ts) - 120s`), deduplicated on `payment_id`, and accounted in integer minor units where every cent is conserved across Bronze, Silver, and Quarantine.
- **Axiom 3 — Snapshot-Isolated Open Storage & Bitemporal Serving:** Storage mutations (`v1 -> v2` schema evolution, `MERGE` upserts, bin-pack compaction) commit as atomic Apache Iceberg v2 snapshots, feeding bitemporal `dbt` SCD Type-2 marts compiled cleanly across `Snowflake`, `Databricks`, and `BigQuery`.

---

## 2. End-to-End 5-Zone Architecture

The platform is organized into five left-to-right processing zones backed by a cross-cutting governance, observability, and Infrastructure-as-Code substrate.

```mermaid
flowchart LR
    subgraph Z1["Zone 1: Synthetic Producers (seed=42)"]
        P1["ISO 20022 pacs.008 &amp;<br/>Card Clearing Generator"]
        P2["Merchant Risk-Tier<br/>CDC Stream (LOW -> HIGH)"]
    end

    subgraph Z2["Zone 2: Ingress &amp; Contract Gate"]
        KFK["Kafka / Redpanda<br/>payments.clearing.v1"]
        REG["BACKWARD Schema<br/>Contract Gate (v1 / v2)"]
        TOK["HMAC-SHA256<br/>PCI PAN Tokenizer"]
    end

    subgraph Z3["Zone 3: Stateful Stream Compute"]
        WM["Watermark Engine<br/>W(t) = max(ts) - 120s"]
        DED["Bounded Idempotency<br/>State (payment_id)"]
        WIN["1m / 5m Tumbling<br/>Settlement Windows"]
        SPK["PySpark Structured<br/>Streaming Adapter"]
    end

    subgraph Z4["Zone 4: Open Lakehouse (Iceberg v2)"]
        DLQ[("bronze.dlq_quarantine<br/>(Schema + >120s Late)")]
        BRZ[("bronze.raw_events<br/>(Append + v1->v2 Evol)")]
        SLV[("silver.cleared_payments<br/>(ACID MERGE + Bin-Pack)")]
    end

    subgraph Z5["Zone 5: Serving &amp; Multi-Cloud SQL"]
        SCD["dbt SCD Type-2<br/>scd2_dim_merchant"]
        PIT["dbt PIT Fact Mart<br/>fct_merchant_settlement_pit"]
        TRN["sqlglot AST Transpiler<br/>Snowflake | Databricks | BigQuery"]
    end

    subgraph SUB["Cross-Cutting Platform Substrate"]
        CON["6-Currency Zero-Cent Conservation Gate"]
        OTL["OpenLineage + OpenTelemetry Spans"]
        TFI["Terraform: AWS MSK/S3/Glue &amp; Databricks Unity Catalog"]
    end

    P1 & P2 --> KFK --> REG
    REG -- "schema violation" --> DLQ
    REG -- "conformant" --> TOK --> BRZ
    TOK --> WM --> DED --> WIN --> SLV
    WM -- "event_ts < W(t)" --> DLQ
    SPK -. "production runtime" .-> WM
    BRZ & SLV --> SCD & PIT --> TRN
    SLV & DLQ -.-> CON
    REG & WM & SLV & PIT -.-> OTL
```

---

## 3. Stateful Stream Semantics & Zero-Cent Financial Conservation

### 3.1 Bounded Out-of-Order Watermarking (`W(t)`)
In distributed clearing networks, payment authorization and settlement confirmations traverse heterogeneous regional switches (`US-EU`, `UK-SG`, `AE-IN`). Let $E = \{e_1, e_2, \dots, e_n\}$ be the arriving stream where each event carries immutable `event_ts` (clearing timestamp at source switch) and `ingest_ts` (broker receipt timestamp).

At stream position $i$, the monotonic high-water mark $M_i$ and watermark $W_i$ are defined as:

$$M_i = \max_{1 \le k \le i} (\text{event\_ts}_k), \qquad W_i = M_i - 120\text{ seconds}$$

Every incoming event that clears the schema gate is classified into one of three deterministic outcomes:
- **Duplicate Replay (`payment_id` already committed within retention horizon):** Dropped idempotently (`dup_settlements_increment = 0`); telemetry increments `replay_dedup_count`.
- **On-Time or Bounded Out-of-Order (`event_ts >= W_i`):** Admitted into its **true historical event-time tumbling window** $[t_{\text{start}}, t_{\text{start}} + 60\text{s})$, ensuring a packet delayed by `85s` still settles inside its authentic clearing minute.
- **Late Straggler Beyond Watermark (`event_ts < W_i`):** Closed regulatory windows are never silently mutated; the event is routed intact to `bronze.dlq_quarantine` with `quarantine_reason = 'LATE_BEYOND_WATERMARK'` for T+1 reconciliation adjustment.

### 3.2 Six-Currency Integer Minor-Unit Conservation
Monetary fields (`amount_minor`, `fee_minor`, `net_settlement_minor`) are stored strictly as 64-bit integers in ISO-4217 minor units (`USD` cents, `EUR` cents, `GBP` pence, `SGD` cents, `AED` fils, `INR` paise). For every currency $c \in \{\text{USD, EUR, GBP, SGD, AED, INR}\}$, the platform enforces an exact post-batch conservation invariant:

$$\sum_{e \in \text{UniqueValidIngress}(c)} \text{amount\_minor}(e) \;=\; \sum_{s \in \text{SilverCleared}(c)} \text{amount\_minor}(s) \;+\; \sum_{q \in \text{DLQLateStragglers}(c)} \text{amount\_minor}(q)$$

Any discrepancy (`cent_drift != 0`) fails both the pipeline health gate and CI (`S-08`).

---

## 4. Open Lakehouse Storage Plane (Apache Iceberg v2)

Raw object stores lack atomic multi-file commits, schema column IDs, and snapshot isolation. Zone 4 models and enforces **Apache Iceberg Format v2** semantics across Bronze and Silver tables:

- **Zero-Rewrite Schema Evolution (`Snap 1 -> Snap 2`):** Each column is tracked by an immutable integer `field_id` rather than positional index or column name alone. When `payment_event.v2.json` introduces optional `fx_quote_id` (`field_id=14`) and `regulatory_corridor` (`field_id=15`), new manifests write v2 files while historical v1 Parquet files remain untouched and return `NULL` for new fields.
- **Optimistic Concurrency & Time-Travel (`VERSION AS OF`):** Streaming micro-batch appends, `MERGE INTO` deduplication commits, and background compactions publish immutable metadata snapshots (`snap_1`, `snap_2`, `snap_3`). Regulatory auditors can query `FOR SYSTEM_TIME AS OF` / `VERSION AS OF snap_1` at any time to reproduce exact pre-compaction, pre-evolution state.
- **Bin-Pack Small-File Compaction (`lakectl compact`):** Micro-batch streaming naturally creates high file counts. Compaction rewrites fragmented data files within a partition (`days(event_ts)`) into consolidated target files (`128 MB` production target) under a `replace` snapshot operation—reducing file-open overhead by `>75%` while asserting `0` row-count or monetary checksum change.

---

## 5. Bitemporal Regulatory Marts & Multi-Cloud SQL Parity

Downstream analytics and regulatory fee audits live in `dbt/` (`staging` -> `intermediate` -> `snapshots` -> `marts`). Merchant risk profiles evolve intraday (`LOW` at `180 bps` -> `HIGH_RISK` at `295 bps`). Instead of overwriting `dim_merchant`, `snapshots/scd2_dim_merchant.sql` maintains half-open validity intervals `[valid_from, valid_to)`.

`marts/fct_merchant_settlement_pit.sql` performs a **bitemporal as-of join** binding every cleared payment's `event_ts` to the exact merchant version active at clearing milliseconds:
- Settlement at `2026-12-28T01:30:00Z` matches `[00:00Z, 03:00Z)` -> **`LOW` (`180 bps`)**.
- Merchant risk review upgrades merchant at `2026-12-28T03:00:00Z`.
- Settlement at `2026-12-28T04:15:00Z` matches `[03:00Z, NULL)` -> **`HIGH_RISK` (`295 bps`)**.

To prevent warehouse lock-in, `lakectl transpile --dialect all` parses every `dbt` SQL model into a `sqlglot` AST and compiles dialect-native DDL/DML for **Snowflake**, **Databricks SparkSQL**, and **Google BigQuery**, verifying AST structural equivalence and type fidelity (`TIMESTAMP_NTZ` / `TIMESTAMP`, `BIGINT` / `INT64`, `TRY_CAST` / `SAFE_CAST`).

---

## 6. Chaos Evaluation Gate (`S-01`..`S-12`) & Multi-Cloud Deployment

Every pull request runs `lakectl eval` across 12 deterministic fault-injection scenarios before code can merge:

| Scenario Range | Subsystem Exercised | Verified Invariant |
|---|---|---|
| **`S-01` – `S-04`** | Ingress Contract Registry & PCI Tokenizer | `v1 -> v2` additive evolution passes; breaking field removal blocked; malformed JSON quarantined; **`0` raw Luhn PANs** in storage or logs |
| **`S-05` – `S-08`** | `120s` Watermark Engine & Conservation Gate | `5%` replay yields **`0` duplicate settlements**; `<=120s` jitter lands in true event-time window; `>120s` stragglers route to DLQ; **`0` cent drift** across 6 currencies |
| **`S-09` – `S-12`** | Iceberg v2 Snapshots, `dbt` SCD2 & `sqlglot` | Time-travel to `snap_1` preserved across `v2` evolution & bin-pack compaction (`>75%` fewer files); PIT SCD2 fees exact to `0` bps; **`3/3` warehouse dialects** compile cleanly |

### Production Cloud Mapping (`infra/terraform/`)
| Architectural Layer | Local Reference (`lakectl`) | AWS Production Stack (`infra/terraform/aws`) | Databricks Lakehouse Stack (`infra/terraform/databricks`) |
|---|---|---|---|
| **Streaming Broker & Registry** | Redpanda / in-memory replay log + JSON/Avro Contract Gate | **Amazon MSK** (TLS + IAM auth) + **AWS Glue Schema Registry** (`BACKWARD`) | **Kafka / Confluent** or **MSK** + Schema Registry enforced at Bronze ingress |
| **Stream Compute & Watermarks** | `WatermarkEngine` (`120s`) + `adapters/pyspark_streaming.py` | **Amazon EMR Serverless** / **Managed Flink** (`PySpark` Structured Streaming) | **Delta Live Tables (DLT)** / **Structured Streaming** (`withWatermark("120 seconds")`) |
| **ACID Open Table Format** | Apache Iceberg v2 metadata, manifests & compaction engine | **Apache Iceberg v2 on Amazon S3** (`SSE-KMS`) registered in **AWS Glue Data Catalog** | **Unity Catalog Managed Iceberg / Delta UniForm** with **Liquid Clustering** + Predictive Optimization |
| **Serving & Governance** | `dbt` SCD2 + `sqlglot` (`snowflake`, `databricks`, `bigquery`) | **Amazon Athena v3** / **Snowflake on AWS** + **AWS Lake Formation** column tags | **Databricks SQL Serverless** + **Unity Catalog** row filters, column masks & system lineage |
