# 24-Topic Staff Data Platform Rosetta Guide (`TOPICS.md`)

Read top to bottom: every distributed data-engineering concept implemented in `streaming-lakehouse-contracts` is mapped side-by-side across **AWS Native**, **Databricks**, **Snowflake**, and **Google Cloud (GCP)**, together with the exact module/test that proves it offline.

---

## Part 1 — Streaming Ingress, Producer Contracts & PCI Security (`Topics 1–6`)

| # | Topic | Where in Repo | AWS Native (`MSK` / `Glue`) | Databricks Lakehouse | Snowflake / GCP (`Pub/Sub` + `BQ`) | Proof / Chaos Gate |
|---|---|---|---|---|---|---|
| 1 | **At-Least-Once vs End-to-End Exactly-Once** | `watermark_engine.py`, `adapters/pyspark_streaming.py` | MSK idempotent producer + Spark/Flink checkpointed Iceberg `MERGE` | Structured Streaming RocksDB watermark dedup + Delta/Iceberg `MERGE` | Snowpipe Streaming offset tokens / GCP Pub/Sub + Dataflow `Deduplicate` | **`S-05`**: `5%` (`250`) replayed `payment_id`s -> `0` duplicate settlements |
| 2 | **Schema Registry & `BACKWARD` Compatibility** | `contracts/payment_event.v1.json`, `v2.json` | **AWS Glue Schema Registry** (`BACKWARD` / `FULL` Avro & JSON Schema) | Confluent / Glue Registry + DLT `@dlt.expect_or_quarantine` | Snowflake Schema Detection + Evolution / Pub/Sub Avro Topic Schema | **`S-01` & `S-02`**: additive `v2` passes; dropping `amount_minor` blocked |
| 3 | **Dead-Letter Queue (DLQ) & Poison-Pill Quarantine** | `bronze.dlq_quarantine` (`SCHEMA_CONTRACT_VIOLATION`) | MSK DLQ topic + S3 Iceberg quarantine table with replay payload | DLT quarantine expectation table / Auto Loader `_rescued_data` | Snowpipe error notifications / Dataflow side-output to BigQuery DLQ | **`S-03`**: malformed payloads quarantined with `0` pipeline crash |
| 4 | **Shift-Left PCI-DSS PAN Tokenization** | `HMAC-SHA256` tokenizer at Zone 2 ingress | Lambda / Flink ingress tokenizer backed by **AWS KMS** secret | Unity Catalog UDF / Secret-scoped streaming map before Bronze write | Snowflake External Tokenization (Protegrity) / Cloud KMS + DLP | **`S-04`**: Luhn scan across Bronze/Silver/logs = `0` raw PANs |
| 5 | **Partition-Key Ordering & Hot-Shard Avoidance** | Kafka key `merchant_id` + bucketed storage | MSK topic partitions keyed on `merchant_id` (salted for mega-merchants) | Kafka partition affinity + **Liquid Clustering** `(merchant_id, event_ts)` | Snowpipe micro-partitions / Pub/Sub ordering keys | Deterministic per-merchant ordering in `seed=42` |
| 6 | **Change Data Capture (CDC) Dimension Feeds** | Merchant risk-tier transitions (`LOW -> HIGH_RISK`) | **AWS DMS** / Debezium Kafka Connect -> S3 Iceberg CDC | **Lakeflow Connect** / DLT `APPLY CHANGES INTO ... STORED AS SCD TYPE 2` | Snowflake Streams & Dynamic Tables / Datastream -> BigQuery | **`S-11`**: intraday merchant `fee_bps` upgrade captured cleanly |

---

## Part 2 — Stateful Stream Compute, Watermarks & Financial Math (`Topics 7–12`)

| # | Topic | Where in Repo | AWS Native (`EMR` / `Flink`) | Databricks Lakehouse | Snowflake / GCP (`Dataflow`) | Proof / Chaos Gate |
|---|---|---|---|---|---|---|
| 7 | **Event-Time vs Processing-Time Semantics** | `event_ts` (switch clearing time) vs `ingest_ts` | Managed Flink `WatermarkStrategy` on `event_ts` | `df.withWatermark("event_ts", "120 seconds")` | Dynamic Tables event-time lag / Dataflow Beam event timestamps | **`S-06`**: delayed packet settles in clearing minute, not arrival minute |
| 8 | **Bounded Out-of-Orderness Watermark `W(t)`** | `W(t) = max(event_ts) - 120s` | Flink `forBoundedOutOfOrderness(Duration.ofSeconds(120))` | Spark Structured Streaming watermark horizon (`120s`) | Dataflow allowed lateness (`120s`) + watermark triggers | **`S-06` & `S-07`**: exact boundary split at `120s` |
| 9 | **Bounded Deduplication State & TTL** | `seen_payment_ids` horizon state store | Flink RocksDB keyed state with `StateTtlConfig` | Spark **RocksDB state store** (`spark.sql.streaming.stateStore.providerClass`) | Dataflow Windmill state bag with GC timer | Memory bounded to active watermark window (`O(W)`) |
| 10 | **Tumbling `1m` & `5m` Settlement Windows** | `window_1m_settlements` / `5m` liquidity rollups | Flink `TumblingEventTimeWindows.of(Time.minutes(1))` | `F.window("event_ts", "1 minute")` | BigQuery `TUMBLE(tbl, DESCRIPTOR(event_ts), INTERVAL 1 MINUTE)` | Closed windows emitted immutably once `window_end <= W(t)` |
| 11 | **Late-Straggler Routing Without Mutating Closed Cutoffs** | `event_ts < W(t)` -> `bronze.dlq_quarantine` | Flink `OutputTag<Payment>("late-stragglers")` side output | Custom `transformWithState` / `foreachBatch` watermark comparison | Dataflow late-data side output -> T+1 accounting adjustment ledger | **`S-07`**: `>120s` stragglers quarantined; closed windows unchanged |
| 12 | **Integer Minor-Unit Accounting & Conservation Gate** | `amount_minor: int` across 6 ISO-4217 currencies | Athena/Spark `BIGINT` sums + Step Functions reconciliation check | `BIGINT` / `DECIMAL(18,0)` + DLT pipeline-level sum assertion | Snowflake `NUMBER(18,0)` / BigQuery `INT64` conservation assertion | **`S-08`**: `cent_drift == 0` across `USD/EUR/GBP/SGD/AED/INR` |

---

## Part 3 — Open Lakehouse Internals: Apache Iceberg v2 (`Topics 13–18`)

| # | Topic | Where in Repo | AWS Native (`S3` + `Glue`) | Databricks (`Unity Catalog`) | Snowflake / GCP (`BigLake`) | Proof / Chaos Gate |
|---|---|---|---|---|---|---|
| 13 | **ACID Snapshot Isolation & Manifest Trees** | `iceberg_store.py` (`snap_1`, `snap_2`, `snap_3`) | S3 Iceberg `metadata.json` -> manifest list -> manifests + **Glue** atomic swap | **Unity Catalog Managed Iceberg** / Delta Log + `UniForm` Iceberg metadata | **Snowflake Managed/External Iceberg** / **GCP BigLake** Iceberg | **`S-09`**: concurrent readers never observe partial writes |
| 14 | **Zero-Rewrite Schema Evolution via Column IDs** | `field_id` `14` (`fx_quote_id`), `15` (`regulatory_corridor`) | Athena / Spark `ALTER TABLE ... ADD COLUMNS` (metadata-only) | Unity Catalog `ADD COLUMN` with column mapping (`id` mode) | Snowflake `ALTER ICEBERG TABLE` / BigLake schema evolution | **`S-01`**: `v1` + `v2` rows read seamlessly without rewriting `snap_1` |
| 15 | **Hidden Partitioning & Partition Evolution** | `days(event_ts)`, `bucket(16, merchant_id)` | Iceberg hidden transforms (no brittle `dt=YYYY-MM-DD` query filters required) | **Liquid Clustering** (`CLUSTER BY (merchant_id, event_ts)`) — zero partition lock-in | Snowflake automatic micro-partition clustering / BQ `DATE(event_ts)` | Eliminates silent full-table scans from string partition mismatches |
| 16 | **Copy-on-Write (CoW) vs Merge-on-Read (MoR)** | Idempotent `MERGE INTO` on `payment_id` | Iceberg v2 positional/equality delete files (`MoR`) for fast streaming writes | Deletion Vectors (`MoR` fast writes) compacted asynchronously into Parquet | Snowflake Iceberg CoW / BigQuery storage write upsert | Documented in `ADR-003` & `LLD.md` |
| 17 | **Small-File Bin-Pack Compaction** | `lakectl compact` (`24` micro-files -> `3` files) | **AWS Glue Automatic Compaction** / Iceberg `rewrite_data_files` (`binpack`) | **Predictive Optimization** (`OPTIMIZE` bin-packing + Hilbert Liquid Clustering) | Snowflake auto-compaction / BigLake managed compaction | **`S-10`**: `>75%` file reduction, `0` row or cent delta |
| 18 | **Time-Travel, WAP Branching & Snapshot GC** | `query_as_of(snapshot_id='snap_1')` | `SELECT * FROM tbl FOR VERSION AS OF <snap_id>` + `expire_snapshots` | `SELECT * FROM tbl VERSION AS OF <v>` + `VACUUM` | Snowflake `AT(TIMESTAMP => ...)` / BigQuery `FOR SYSTEM_TIME AS OF` | **`S-09`**: `snap_1` remains queryable after `v2` evolution & compaction |

---

## Part 4 — Bitemporal `dbt`, Multi-Cloud SQL & Platform Ops (`Topics 19–24`)

| # | Topic | Where in Repo | AWS Native | Databricks | Snowflake / GCP | Proof / Chaos Gate |
|---|---|---|---|---|---|---|
| 19 | **Bitemporal SCD Type-2 As-Of Joins** | `dbt/snapshots/scd2_dim_merchant.sql` + `fct_merchant_settlement_pit.sql` | Athena/Trino range join on `(merchant_id)` + `[valid_from, valid_to)` | Spark range-join optimization / `AS OF JOIN` | **Snowflake native `ASOF JOIN`** / BigQuery equality + interval join | **`S-11`**: `01:30` -> `180 bps` (`LOW`), `04:15` -> `295 bps` (`HIGH_RISK`) |
| 20 | **Medallion `dbt` Layering (`Bronze -> Silver -> Gold`)** | `dbt/models/{staging,intermediate,marts}` | `dbt-athena` / `dbt-glue` over S3 Iceberg | `dbt-databricks` materialized in Unity Catalog | `dbt-snowflake` / `dbt-bigquery` | Clean separation of cleansing, dedup, and business fee logic |
| 21 | **AST SQL Transpilation & Multi-Dialect Parity** | `lakectl transpile --dialect all` (`sqlglot`) | Validates Athena/Trino & SparkSQL ASTs offline | Validates `databricks` SparkSQL dialect offline | Validates `snowflake` & `bigquery` (`INT64`, `TIMESTAMP_TRUNC`) offline | **`S-12`**: `3/3` warehouse dialects compile with `0` AST errors |
| 22 | **OpenLineage & Streaming Watermark Observability** | Structured span emitter (lag, DLQ ratio, `snap_id`) | CloudWatch EMF + **Amazon DataZone** / Márquez OpenLineage | **Unity Catalog System Tables** (`system.access.column_lineage`) + Lakeview | Snowflake Access History / Dataplex Lineage + Cloud Monitoring | Every run emits watermark lag, DLQ counts & snapshot lineage |
| 23 | **Least-Privilege Lakehouse IaC (`Terraform`)** | `infra/terraform/aws` & `infra/terraform/databricks` | Separate Ingest-Writer vs Analytics-Reader IAM + **KMS CMK** + **Lake Formation** | `databricks_storage_credential`, `external_location`, `catalog` grants | Terraform Snowflake grants / BigQuery dataset IAM & Policy Tags | `terraform validate` clean across modular IaC |
| 24 | **Deterministic Chaos Engineering for Data Platforms** | `lakectl eval` (`seed=42`, `S-01`..`S-12`) | CI gate before deploying Glue/EMR/MSK changes | CI gate before promoting DLT / `dbt` bundles (`DABs`) | CI gate before `dbt` Slim CI merge to `main` | `scenarios 12/12 | cent_drift 0 | dup_settlements 0 | PASS` |

---

## Staff Data Platform Interview Talk Track (90 Seconds)

> "I built a reference streaming payments lakehouse on synthetic multi-currency clearing data (`AegisPay`, `seed=42`) to close the exact seams that cause production incidents between Kafka, Spark, Iceberg, and `dbt`.
>
> At **Zone 2 ingress**, producer events pass a `BACKWARD`-compatible JSON/Avro schema gate and keyed `HMAC-SHA256` PAN tokenization *before* touching object storage—so breaking changes fail in CI, poison pills route to a typed DLQ, and zero raw card PANs ever enter PCI scope in Bronze.
>
> In **Zone 3 stream compute**, a `120-second` event-time watermark engine (`W(t) = max(ts) - 120s`) paired with bounded `payment_id` deduplication absorbs `5%` broker replays with zero duplicate settlements, places `<120s` network-jittered packets into their true historical 1-minute clearing window, and quarantines `>120s` stragglers without corrupting closed regulatory windows. Every amount is tracked in 64-bit integer minor units across 6 currencies with an automated zero-cent conservation gate.
>
> **Zone 4** commits to **Apache Iceberg v2**, proving metadata-only `v1 -> v2` column-ID evolution and `24 -> 3` small-file bin-pack compaction while preserving `VERSION AS OF` time-travel to `Snap 1`. Finally, **Zone 5** runs bitemporal `dbt` SCD Type-2 as-of merchant fee joins (`180 bps` before risk upgrade vs `295 bps` after), AST-transpiled via `sqlglot` across **Snowflake, Databricks, and BigQuery**, and backed by modular **AWS (`MSK`/`S3`/`Glue`) and Databricks (`Unity Catalog`) Terraform**."
