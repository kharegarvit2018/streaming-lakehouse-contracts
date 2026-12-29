# Streaming Payments Lakehouse & Data Contracts

**A deterministic, synthetic payments-clearing reference for the seam between an at-least-once event stream and exact regulatory marts: YAML producer contracts, PAN tokenization before the broker, an event-time watermark engine (`W = max(event_ts) - 120 s`), an Iceberg-style snapshot layer over PyArrow Parquet, valid-time SCD Type 2 marts and multi-dialect SQL transpilation.**

Reference data pipelines usually run on clean, ordered CSVs. Real clearing systems replay messages, deliver events out of order, change schemas mid-flight, fragment object storage into tiny files, and join today's merchant fee tier onto last quarter's settlements. This repository models those problems in one small, runnable, deterministic implementation (`lakectl`), and it is explicit about which parts are real code and which are stand-ins.

What the code does:
- **At-least-once, Kafka-style ingress.** An in-process, in-memory partitioned log (4 partitions, keyed by `merchant_id`) with offset commit and replay. Each raw event first passes a **YAML data contract** (`BACKWARD` check between versions, Luhn, ranges, timestamp plausibility) at the producer edge; the card number is tokenized (**HMAC-SHA256**) **before** the event is published to the broker. Rejects go to redacted dead-letter (DLQ) files.
- **Event-time watermark engine.** `W = max(event_ts) - 120 s`, evaluated per event: in-bound out-of-order events keep their true 1-minute window, events more than 120 s behind the maximum are quarantined, replays are dropped by an idempotency ledger with horizon-based eviction, a reference-clock ceiling stops a far-future timestamp from moving the watermark, and a jump guard holds large leaps that stay inside the clock.
- **Iceberg-style lakehouse layer** written in Python over PyArrow Parquet (not the `pyiceberg` library and not Apache Iceberg): versioned JSON metadata, snapshots with a manifest checksum, compare-and-swap commits, name-based additive schema evolution, snapshot time travel and small-file compaction.
- **Valid-time SCD Type 2 marts** built in DuckDB (SQL embedded in `src/lakectl/marts.py`), with integer minor-unit money math and a per-currency conservation check. The same SQL is transpiled with `sqlglot` to **Snowflake**, **Databricks** and **BigQuery** and re-parsed (never executed there). `dbt` models and AWS / Databricks **Terraform** modules are included as reference code and are not executed by the tests.

All records belong to a deterministic synthetic clearing house ("AegisPay Global Clearing", `seed=42`, 6 ISO-4217 currencies, 40 merchants). No employer or client code or data is used.

## What Is Real and What Is Emulated

| Component | In this repository |
|---|---|
| Kafka / Redpanda | In-process, in-memory Kafka-style log (`broker.py`) with offset commit and replay. It is not durable and has no network protocol. `docker compose` can start a local Redpanda, but the pipeline does **not** consume it (nothing in `src/` reads `REDPANDA_BROKERS`; the compose `lakehouse-runner` just runs `lakectl eval`). |
| Apache Iceberg | **Not Iceberg.** An Iceberg-style metadata layout (`format-version: 2` fields, snapshots, JSON metadata files) implemented in Python over PyArrow Parquet. There is no catalog, no partition spec (specs are empty), no delete files or merge-on-read, no snapshot expiry, and no engine can read it as an Iceberg table. |
| Contracts | A custom YAML contract format (`contracts/payment_event.v1.yaml`, `v2`, and a breaking `v3` fixture) checked by `SchemaRegistry` and `ContractGate`. Not JSON Schema, Avro or Protobuf, and not a hosted schema registry. |
| PAN tokenization | Real HMAC-SHA256 (`tok_` + 32 hex). The key comes from `LAKECTL_PAN_KEY` (at least 16 characters); with no key a random per-process key is used and outputs say `pan_key=ephemeral-demo`. There is no KMS. |
| Delivery semantics | At-least-once delivery with idempotent dedup inside a retained horizon, plus a run-id / batch-index commit marker so a restarted run skips batches that already committed. Not exactly-once end to end (see Known limitations). |
| Marts | Valid-time SCD Type 2 in DuckDB SQL embedded in `marts.py`; persisted to `<warehouse>/gold_marts.duckdb`. |
| Telemetry | A JSON metrics file (`telemetry/metrics.json`: counters and stage durations in ms). OpenLineage and OpenTelemetry are not implemented. The Airflow DAG's lineage task only logs a dict. |
| PySpark | `adapters/spark_streaming.py` builds a Structured Streaming plan (Kafka source, SQL contract predicate, `sha2` token, `withWatermark` + `dropDuplicates`, append writes). Tested **only against a test double**; `pyspark` is not a test dependency and the adapter has never run on a cluster. It is not behaviour-equivalent to the Python engine (see below). |
| dbt | Models under `dbt/` are **not executed** by the tests or CI and have diverged from the tested marts (see Known limitations). |
| Terraform | Two reference modules. CI runs `terraform fmt -check` and `terraform init -backend=false` + `terraform validate` on both (job `terraform-validate` in `.github/workflows/ci.yml`). Nothing is planned or applied. |
| Airflow DAG | `orchestration/airflow_dag.py` is a reference DAG (it imports without Airflow via fallback shims). It is not run or tested. |

Output of a real run (amounts and counts are seed-deterministic; snapshot ids are time-based):

```text
$ lakectl run --events 5000 --seed 42 --warehouse ./warehouse
run complete | bronze=5000 | silver=4600 | dlq_contract=50 | dlq_late=100 | replays_suppressed=250 | conflicts=0 | out_of_contract=13 | unaccounted=0 | quarantine_dropped=0 | cent_drift=0 | pan_key=ephemeral-demo

$ lakectl compact --warehouse ./warehouse
compact complete | table=silver_payments | files 6->1 | rows=4600 | minor_units=575158364 | snapshot=<id>

$ lakectl transpile --dialect all
transpiled | dialect=snowflake | model=dim_merchant_scd2 | ast=Select | valid=True
...          (5 models x 3 dialects = 15 lines, all valid=True)

$ lakectl eval
...
scenarios 14/14 | cent_drift 0 | dup_settlements 0 | dialects 3/3 | PASS
```

Here "bronze" is the raw synthetic event list (held in memory as the simulated external source); there is no persisted Bronze table.

## Architecture

```mermaid
flowchart LR
    Z1["Zone 1: Synthetic source (seed=42)<br/>5,000 card-clearing events (raw PAN in memory)<br/>merchant changes + FX rates as reference data"] --> Z2["Zone 2: Producer edge<br/>YAML contract gate (v1/v2)<br/>HMAC PAN token + IP mask<br/>then publish to in-memory log"]
    Z2 -- "contract breach" --> DLQ[("warehouse/quarantine/*.jsonl<br/>contract, late, conflict, outlier<br/>(PAN-redacted)")]
    Z2 -- "PAN-free events, key = merchant_id" --> Z3["Zone 3: Watermark engine<br/>W = max(event_ts) - 120 s<br/>payment_id ledger + payload fingerprint<br/>1m tumbling / 5m sliding state"]
    Z3 -- "late > 120 s, conflict, outlier" --> DLQ
    Z3 -- "accepted rows (6 micro-batches)" --> Z4["Zone 4: Silver (Iceberg-style)<br/>Parquet + JSON metadata<br/>schema 0 -> 1 additive evolution, compaction"]
    Z4 --> Z5["Zone 5: Gold marts (DuckDB)<br/>valid-time SCD2 point-in-time join<br/>sqlglot transpile to 3 dialects (not executed)"]

    subgraph Substrate["Cross-cutting"]
        SUB1["Conservation check<br/>(6 currencies, integer minor units, late-DLQ share <= 5%)"]
        SUB2["JSON telemetry<br/>(counters, stage timings)"]
        SUB3["Reference only: dbt models, Terraform,<br/>Airflow DAG, PySpark adapter (not on the run path)"]
    end
```

| Zone | Control | Failure mode addressed |
|---|---|---|
| **1. Synthetic source (`seed=42`)** | Deterministic events with integer minor-unit amounts and labelled chaos: 8% out-of-order (65-110 s behind the maximum), 2% stragglers (260-540 s behind), 5% replays, 2% schema-v2 events, 1% poison pills. A 40-merchant change log (12 merchants move `LOW`/180 bps to `HIGH_RISK`/295 bps at `2026-06-01T03:00:00Z`) and a 6-currency FX table are loaded as reference data. | Floating-point cent drift; happy-path-only demos |
| **2. Producer edge** | YAML contract gate (types, enums, ranges, Luhn on the card field, `event_ts` bounds against the processing clock, payload depth/size limits, **strict ASCII formats on `payment_id` / `merchant_id` / `corridor`** that cannot hold a card number, NFKC normalisation, undeclared fields rejected as `UNKNOWN_FIELD`, and a Luhn check on the digit projection as a second layer; a rejected value is never stored, only its field name and length), then HMAC-SHA256 tokenization and IP subnet masking, then publish. The broker refuses any record that still has `card_pan`. | Breaking producer changes; raw card numbers reaching the log, the DLQs or storage |
| **3. Watermark engine** | `W = max(event_ts) - 120 s` per event, payload-aware dedup (`DUPLICATE_REPLAY` vs `DUPLICATE_CONFLICT`), horizon-based state eviction, processing-clock ceiling and watermark-jump guard. | Double-counted settlements under at-least-once delivery; one bad timestamp stranding legitimate events |
| **4. Silver (Iceberg-style)** | Append-only micro-batch Parquet files with a snapshot per commit, compare-and-swap metadata commits, SHA-256 manifest check on read, additive schema evolution, bin-pack compaction. | Small-file build-up; unversioned table state |
| **5. Gold marts and SQL** | Valid-time SCD2 merchant dimension joined at `event_ts` (left join, unmatched payments flagged `UNATTRIBUTED`), integer half-up fees and FX, per-currency conservation, `sqlglot` transpilation to Snowflake / Databricks / BigQuery. | Retroactive fee misattribution from current-state joins; single-warehouse SQL |

**Design documentation (`docs/`)**
- **[Interactive Architecture & Zoned SVG Showcase (`docs/index.html`)](docs/index.html)** (GitHub Pages: `Settings -> Pages -> Deploy from branch: main /docs`)
- **[High-Level Design (`docs/HLD.md`)](docs/HLD.md)**: zones, watermark and conservation rules, snapshot model, the 14 chaos scenarios, and a labelled target-design cloud mapping
- **[Low-Level Design (`docs/LLD.md`)](docs/LLD.md)**: contract format, gate error codes, engine state machine, Silver schema and metadata layout, mart SQL, transpile output, Spark adapter, Terraform contents
- **[Architecture Decision Records (`docs/ADR.md`)](docs/ADR.md)**: 6 ADRs, each with what is implemented and what is target design
- **[24-Topic Rosetta Guide (`docs/TOPICS.md`)](docs/TOPICS.md)**: concept-to-service mapping across AWS, Databricks, Snowflake and Google Cloud (a design aid, not a deployment), with the in-repo proof for each topic where one exists

## Quickstart

```bash
# 1. Install package & developer toolchain (Python 3.10+; CI runs 3.11-3.13)
pip install -e ".[dev]"

# 2. Optional: fix the PAN key so a run can be resumed or repeated in a new process
export LAKECTL_PAN_KEY="at-least-16-chars-demo-key"   # without it: pan_key=ephemeral-demo

# 3. Run the deterministic 5,000-event pipeline, compaction and SQL transpilation
lakectl run --events 5000 --seed 42 --warehouse ./warehouse    # --warehouse defaults to $LAKEHOUSE_DATA_DIR
lakectl compact --warehouse ./warehouse
lakectl time-travel --warehouse ./warehouse                    # lists snapshots; add --snapshot-id <id> to read one
lakectl inspect --warehouse ./warehouse                        # metadata version, snapshot count, mart row counts
lakectl transpile --dialect all                                # default: snowflake databricks bigquery

# 4. Execute the 14-scenario chaos & conservation gate
lakectl eval

# 5. Run the hermetic pytest suite (coverage gate: 95%; no network required)
pytest -q
```

Exit codes: `0` success, `1` an invariant failed (`run` when reconciliation fails, `eval` when any scenario fails), `2` operational errors with a one-line message (for example re-running in a warehouse that holds a different run, or a table that would silently roll back; `--accept-rollback` overrides the latter). `run` and `eval` also exit `1` when any event is unaccounted for, the quarantine overflowed its caps, or a file could not be scanned.

### Optional: Local Redpanda Broker & Terraform Checks

```bash
# Starts a local Redpanda; the pipeline itself uses the in-process log and does not read from it
docker compose up -d

# Reference Terraform modules (CI runs fmt-check, init -backend=false and validate; nothing is applied)
terraform -chdir=infra/terraform/aws_iceberg_lakehouse init -backend=false
terraform -chdir=infra/terraform/aws_iceberg_lakehouse validate
terraform -chdir=infra/terraform/databricks_unity_catalog init -backend=false
terraform -chdir=infra/terraform/databricks_unity_catalog validate
```

## Chaos Evaluation Suite (`lakectl eval`)

`lakectl eval` runs **14 deterministic scenarios (`S-01`-`S-14`)**: backward-compatible `v1 -> v2` evolution (S-01), breaking-contract rejection (S-02), poison-pill DLQ routing, 50 of 50 (S-03), out-of-order events kept in their event-time window (S-04), stragglers more than 120 s late quarantined with closed windows unchanged (S-05), replay deduplication with 0 duplicate settlements (S-06), no PAN found across 17 scanned sinks by a heuristic scan of names, raw bytes and decoded values, with unscannable files counted as a failure (S-07), snapshot time travel restoring the pre-evolution state (S-08), compaction with no row or cent change, `6 -> 1` files (S-09), point-in-time SCD2 attribution, `LOW`/180 bps before 03:00Z and `HIGH_RISK`/295 bps after (S-10), 6-currency cent conservation (S-11), `3/3` dialects transpiling and re-parsing (S-12), forged future timestamps not stranding legitimate events, checked against the edge bound, the clock ceiling and the jump guard separately, the last by showing 1,593 late events without it versus 100 with it (S-13), and crash-and-restart leaving no duplicate Silver rows (S-14). The suite runs in a temporary warehouse unless `--warehouse` is given.

## Known limitations

- **Simulated source holds raw PANs.** The synthetic generator keeps Luhn-valid card numbers in memory as the stand-in for an external producer. The pipeline tokenizes them at the edge, before the broker, but the generator itself is not PCI-scoped code.
- **The broker is not durable.** It is an in-memory Python object. "Restart" means re-running the process: the deterministic stream is replayed from the start to rebuild engine state (an O(n) replay), and batches whose commit marker is already in the table are skipped. Restart also needs the same PAN key and dataset, so set `LAKECTL_PAN_KEY`. There is no cross-process lock.
- **At-least-once, not exactly-once.** Dedup is idempotent only inside the retained horizon (watermark delay + 3,600 s by default). A replay older than the horizon is behind the watermark; if it matches an id already committed to Silver it is a duplicate, otherwise it is quarantined as `REPLAY_OR_LATE_BEYOND_HORIZON`. Any DLQ re-drive must dedupe against Silver. The committed-id index grows with Silver rows.
- **One global watermark.** A single `max(event_ts)` for the whole stream (no per-partition or per-key watermarks), with a jump guard. In a lagging stream, a valid event whose timestamp is near the processing clock moves the watermark and sends events up to about 120 s older than the new watermark to the late DLQ (the same property as any bounded-out-of-orderness watermark; per-key or per-partition watermarks are the mitigation). It is bounded out-of-orderness; Beam "allowed lateness" and Flink/Spark watermark semantics are different mechanisms.
- **The clock is a processing clock, and it can be ratcheted.** The watermark never passes `processing clock + 60 s`, so an attacker who can only forge `event_ts` is capped, but one who can feed events that are valid right up to the clock can still advance it ahead of slower legitimate events. The pipeline clock is a deterministic simulated processing clock (injectable `clock=`, bounded to 7 days from the dataset base), never a record or event field. A backfill older than 24 h needs `ContractGate(backfill_max_age_sec=...)`; the future bound still applies. The engine's auto-resync after a leap is opt-in (`outlier_resync_after`, off by default), so a genuine idle gap longer than the jump limit is held as outliers until it is enabled.
- **PAN protection is structural plus heuristic.** Identifier fields have strict ASCII formats (at most 8 consecutive digits, at most 12 digits across `payment_id`, `merchant_id` and `corridor`), so a card number cannot be stored in them; DLQ values are kept only when they fit those formats. The remaining Luhn-on-digit-projection check and the S-07 scan are heuristics (they look through separators, Unicode digits, zero-width characters, letters, base64 and hex, but not every encoding, and a binary file scan is strict). About one in ten random long numeric strings passes Luhn.
- **Quarantine is capped, memory is not.** Each quarantine file keeps at most 10,000 records and 8 MiB, each record at most 8 KiB; overflow writes a `{"_dropped": n}` line and fails the run (`quarantine_dropped > 0`). The in-memory DLQ lists and `outcomes` are unbounded, and the committed-id index that catches beyond-horizon replays grows with Silver rows (about 174 bytes per row).
- **Rollback is detected, not prevented.** If the version hint records a commit newer than any valid metadata file (corrupt or deleted), the CLI refuses with `--accept-rollback` as the escape hatch; with the hint also removed the loss is undetectable. Nothing is signed.
- **Fixed 5% late-share bound.** Reconciliation fails if more than 5% of events land in the late DLQ.
- **SQL is parsed, not executed, on the targets.** The five mart models are transpiled with `sqlglot` and re-parsed; they are never run on Snowflake, Databricks or BigQuery. Only the DuckDB version runs.
- **Valid-time, not bitemporal.** The SCD2 dimension has valid-from/valid-to only. There is no recorded-at (system-time) axis, so it cannot answer "what did we believe at time T".
- **Iceberg-style, not Iceberg.** No catalog, no partition specs, no delete files, no snapshot expiry. Schema reads are by column **name** (the field ids are recorded but not used for reads); renames are unsupported. Commits are a temp file plus a hard-link create (compare-and-swap); an interrupted commit is recovered on the next open, metadata files are hash-chained, and manifests and data files carry SHA-256 checksums verified on read. Nothing is signed: an attacker who can rewrite the whole warehouse consistently is not stopped. No concurrent-reader test exists.
- **Spark adapter diverges.** It uses `sha2(key || pan)` (not HMAC), a SQL predicate without Luhn, timestamp-plausibility or payload-conflict logic, `dropDuplicates(["payment_id", "event_ts"])`, and plain append writes with no `MERGE`; events behind the watermark are dropped by Spark, not quarantined. It has never run against Spark.
- **dbt and Terraform are not executed.** The dbt models read source tables that `lakectl` does not produce (`event_id`, `payer_account_hash`, `fraud_score`, ...), use float division and an `INNER JOIN` on FX, and match FX on currency only, so they differ from the DuckDB marts that the tests verify. Terraform is only format-checked and validated in CI.
- **Airflow DAG.** Several tasks are `echo` placeholders, the dbt tasks inherit the source mismatch above, and `lakectl run` / `compact` in the DAG need `LAKEHOUSE_DATA_DIR` and a fixed `LAKECTL_PAN_KEY` to work.
- **The GCP mapping is a design.** `docs/TOPICS.md` and the HLD describe how the concepts correspond to Google Cloud services; nothing here is deployed to or tested on GCP.
- **The `--dialect all` transpile check is a parse check only.** It proves the generated SQL re-parses in the target dialect, not that it returns the same rows.

## Project Layout

```text
streaming-lakehouse-contracts/
  contracts/          YAML payment-event contracts (v1, v2 additive, v3 breaking fixture)
  src/lakectl/        CLI (cli.py), contracts + registry + gate (contracts.py), tokenizer and redaction (pii.py),
                      in-memory broker (broker.py), watermark engine (watermark.py), Iceberg-style store
                      (iceberg_store.py), DuckDB marts + sqlglot transpile (marts.py), reconciliation
                      (reconcile.py), synthetic generator (synth.py), telemetry (telemetry.py), pipeline + chaos evals (evals.py)
    adapters/         spark_streaming.py: PySpark Structured Streaming plan builder (test double only)
  dbt/                reference models, snapshot and singular tests (not executed; differ from the DuckDB marts)
  infra/terraform/    reference modules: aws_iceberg_lakehouse (KMS, S3, MSK Serverless, Glue, Athena, IAM) and
                      databricks_unity_catalog (UC catalog/schemas, Delta table, grants, job); CI validates both
  orchestration/      airflow_dag.py: reference DAG (not run)
  docs/               GitHub Pages showcase (index.html, og-preview.png), HLD, LLD, ADR, TOPICS
  tests/              hermetic tests: contracts and DLQ, watermark and dedup, Iceberg-style store, marts and
                      transpile, CLI and evals, red-team regressions (232 tests, 98.79% line coverage)
```
