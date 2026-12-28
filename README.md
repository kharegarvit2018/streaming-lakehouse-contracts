# Streaming Payments Lakehouse & Data Contracts

**A deterministic, CI-verifiable reference for the hardest production data-platform seam: from an at-least-once payment stream to zero-drift regulatory marts, with producer data contracts, `120s` event-time watermarks, an Iceberg-v2-style snapshot table layer, bitemporal SCD Type-2 joins and multi-dialect SQL.**

Most reference data pipelines work only on clean, ordered CSVs. In real clearing systems, brokers replay `5%` duplicate messages, cross-border packets arrive out of order, upstream services evolve schemas mid-flight, micro-batches fragment object storage into tiny Parquet files, and naive `JOIN dim_merchant` queries retroactively apply today's merchant fee tier to last quarter's settlements.

This repository models that end-to-end seam in one deterministic, CI-verifiable reference implementation:
- **At-least-once, Kafka-style ingress** (an in-process log with broker replay) gated by **`BACKWARD` JSON schema contracts**, **HMAC-SHA256 PCI PAN tokenization** and structured **DLQ quarantine**.
- **`120s` event-time watermark engine** (`W(t) = max(event_ts) - 120s`) absorbing network jitter into true historical `1m`/`5m` windows while quarantining `>120s` late stragglers without mutating closed windows. A `PySpark Structured Streaming` adapter is included and unit-tested against a Spark test double.
- **Iceberg-v2-style lakehouse layer**, implemented in Python over PyArrow Parquet (not the `pyiceberg` library), supporting zero-rewrite `v1 -> v2` column-ID schema evolution, snapshot time-travel and bin-pack small-file compaction.
- **Bitemporal SCD Type-2 regulatory marts** transpiled and AST-verified across **`Snowflake`**, **`Databricks`** and **`BigQuery`** via `sqlglot`. `dbt` models and AWS / Databricks **Terraform modules** are included as reference code.

All records belong to a deterministic synthetic clearing house (**"AegisPay Global Clearing"**, `seed=42`, 6 ISO-4217 currencies). Zero employer or client code or data is used.

## What Is Real and What Is Emulated

| Component | In this repository |
|---|---|
| Kafka / Redpanda | In-process Kafka-style log with at-least-once replay. `docker compose` can start a local Redpanda broker, but the pipeline does not consume it yet. |
| Apache Iceberg v2 | Iceberg-style metadata, snapshots, schema evolution and compaction implemented over PyArrow Parquet. |
| Contracts | JSON schema contracts (`v1`, `v2` and breaking fixtures). Avro is not implemented. |
| Telemetry | A JSON latency collector. OpenLineage and OpenTelemetry are not implemented. |
| PySpark | `foreachBatch` `MERGE` adapter, tested against a Spark test double rather than a live cluster. |
| dbt | SQL models included; not executed by the tests or CI. |
| Terraform | Two reference modules; not yet validated in CI or applied. |

```text
$ lakectl run --events 5000 --seed 42 --warehouse ./warehouse
run complete | bronze=5000 | silver=4600 | dlq_contract=50 | dlq_late=100 | replays_suppressed=250 | cent_drift=0

$ lakectl compact --warehouse ./warehouse
compact complete | table=silver_payments | files 6->1 | rows=4600 | minor_units=574063292 | snapshot=<id>

$ lakectl transpile
transpiled | dialect=snowflake | model=dim_merchant_scd2 | ast=Select | valid=True
...          (5 models x 3 dialects = 15 lines, all valid=True)

$ lakectl eval
scenarios 12/12 | cent_drift 0 | dup_settlements 0 | dialects 3/3 | PASS
```

## Architecture

```mermaid
flowchart LR
    Z1["Zone 1: Event Stream<br/>ISO 20022 pacs.008 &amp; Card<br/>+ Merchant Risk CDC (seed=42)"] --> Z2["Zone 2: Contract Gate<br/>Kafka-style Log + BACKWARD Registry<br/>+ HMAC PAN Tokenizer"]
    Z2 -- "schema / late violation" --> DLQ[("bronze.dlq_quarantine<br/>(Typed Reason + Replay Metadata)")]
    Z2 -- "valid tokenized events" --> Z3["Zone 3: Stream Compute<br/>W(t) = max(ts) - 120s<br/>payment_id Dedup + 1m/5m Windows"]
    Z3 -- "> 120s behind watermark" --> DLQ
    Z3 --> Z4["Zone 4: Open Lakehouse<br/>Iceberg-v2-style Bronze/Silver (PyArrow)<br/>v1->v2 Schema Evol + Compaction"]
    Z4 --> Z5["Zone 5: Serving &amp; Multi-Dialect SQL<br/>SCD2 As-Of Join + sqlglot<br/>Snowflake / Databricks / BigQuery"]

    subgraph Substrate["Cross-Cutting Platform Substrate"]
        SUB1["Zero-Cent Conservation Gate<br/>(6 Currencies, Integer Minor Units)"]
        SUB2["JSON Telemetry<br/>Watermark &amp; Snapshot Latency"]
        SUB3["Terraform Reference Modules<br/>AWS MSK/S3/Glue &amp; Databricks UC"]
    end
```

| Zone | Control | Production Failure Mode Defeated |
|---|---|---|
| **1. Synthetic Stream (`seed=42`)** | Deterministic ISO 20022 & card events in **integer minor units** (`amount_minor`) with injected `5%` broker replay, `<120s` jitter, `>120s` stragglers, and merchant risk-tier transitions | IEEE-754 floating-point cent drift; untestable "happy-path-only" demos |
| **2. Ingress & Contract Gate** | Producer-side JSON contract registry enforcing `BACKWARD` compatibility (`v1 -> v2`), Luhn/ISO-4217 validation, and **HMAC-SHA256 PAN tokenization** before persistence | Breaking upstream deploys crashing downstream jobs; raw 16-digit card PANs leaking into Bronze Parquet |
| **3. Stateful Stream Compute** | Event-time watermark `W(t) = max(event_ts) - 120s` + bounded `payment_id` dedup state + `PySpark Structured Streaming` `foreachBatch` `MERGE` adapter (tested with a Spark test double) | Double-counted settlements under at-least-once delivery; processing-time skew corrupting window cutoffs |
| **4. Open Lakehouse (Iceberg-v2-style)** | Column-ID metadata evolution (`fx_quote_id`, `regulatory_corridor`), snapshot isolation and bin-pack compaction preserving snapshot time-travel | Full-table rewrites on column addition; reader partial-write corruption; small-file metadata bottlenecks |
| **5. Serving & Multi-Dialect SQL** | SCD Type-2 merchant history (`valid_from`, `valid_to`) joined at `event_ts` + `sqlglot` AST transpilation across `Snowflake`, `Databricks`, and `BigQuery` | Retroactive fee/risk misattribution from naive `SCD1` joins; single-warehouse SQL lock-in |

**Design documentation (`docs/`)** describes the target production design. The table above lists what this repository implements today.
- **[Interactive Architecture & Zoned SVG Showcase (`docs/index.html`)](docs/index.html)** *(GitHub Pages ready: `Settings → Pages → Deploy from branch: main /docs`)*
- **[High-Level Design (`docs/HLD.md`)](docs/HLD.md)**: 5-zone architecture, watermark & zero-cent conservation equations, snapshot model, 12 chaos invariants, and a production topology
- **[Low-Level Design (`docs/LLD.md`)](docs/LLD.md)**: contract schemas (`v1`/`v2`), state-machine pseudocode, metadata layout, bitemporal SCD2 SQL, `PySpark` adapter, and Terraform resource specs
- **[Architecture Decision Records (`docs/ADR.md`)](docs/ADR.md)**: 6 ADRs covering producer contracts, `120s` watermarks vs unbounded state, Iceberg v2 vs Hive Parquet, integer minor units, SCD2 PIT joins, and `sqlglot` multi-dialect compilation
- **[24-Topic Interview Rosetta Guide (`docs/TOPICS.md`)](docs/TOPICS.md)**: maps every concept in this repo across **AWS (`MSK`/`Glue`/`Athena`)**, **Databricks (`DLT`/`Liquid Clustering`/`Unity Catalog`)**, **Snowflake (`Dynamic Tables`/`Iceberg`)**, and **GCP (`Pub/Sub`/`Dataflow`/`BigQuery`)**

## Quickstart

```bash
# 1. Install package & developer toolchain (Python 3.11+)
pip install -e ".[dev]"

# 2. Run the deterministic 5,000-event clearing pipeline, compaction and multi-dialect SQL transpilation
lakectl run --events 5000 --seed 42 --warehouse ./warehouse
lakectl compact --warehouse ./warehouse
lakectl transpile            # default dialects: snowflake databricks bigquery

# 3. Execute the 12-scenario chaos & conservation gate (CI blocker)
lakectl eval

# 4. Run the hermetic pytest suite (coverage gate: 95%; no network required)
pytest -q
```

### Optional: Local Redpanda Broker & Terraform Checks

```bash
# Start a local Redpanda broker (the pipeline itself uses an in-process log)
docker compose up -d

# Reference Terraform modules (not yet validated in CI or applied)
terraform -chdir=infra/terraform/aws_iceberg_lakehouse init -backend=false
terraform -chdir=infra/terraform/aws_iceberg_lakehouse validate
terraform -chdir=infra/terraform/databricks_unity_catalog init -backend=false
terraform -chdir=infra/terraform/databricks_unity_catalog validate
```

## Chaos Evaluation Suite (`lakectl eval`)

`lakectl eval` executes **12 deterministic chaos scenarios (`S-01`–`S-12`)** verifying backward-compatible `v1 -> v2` evolution, breaking-contract rejection, poison-pill DLQ routing, zero raw PAN persistence, `5%` replay deduplication, `<=120s` out-of-order window inclusion, `>120s` late-straggler quarantine, 6-currency integer cent conservation (`cent_drift = 0`), snapshot time-travel, bin-pack file compaction, bitemporal SCD2 merchant fee attribution, and `3/3` warehouse SQL AST parity.

## Project Layout

```text
streaming-lakehouse-contracts/
  contracts/          JSON payment & merchant CDC contracts (v1, v2, breaking fixtures)
  src/lakectl/        CLI, contract registry, HMAC tokenizer, 120s watermark engine,
                      Iceberg-style snapshot/compaction manager, sqlglot transpiler, chaos evals
    adapters/         PySpark Structured Streaming adapter
  dbt/                staging, intermediate, SCD2 merchant snapshot, and PIT settlement marts
  infra/terraform/    reference modules: AWS (MSK, S3, Glue, KMS) & Databricks (Unity Catalog)
  orchestration/      DAG / pipeline definitions wiring ingress -> compact -> dbt -> eval gates
  docs/               GitHub Pages showcase (index.html, og-preview.png), HLD, LLD, ADR, TOPICS
  tests/              hermetic unit, property/conservation, SQL parity, and chaos tests
```
