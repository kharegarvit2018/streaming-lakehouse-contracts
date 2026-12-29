# High-Level Design (HLD) — Streaming Payments Lakehouse & Data Contracts

> **Scope & synthetic data notice:** A reference design and a small runnable implementation (`lakectl`) for multi-currency payment clearing. Every payment, card token, merchant risk transition and FX rate belongs to a deterministic synthetic institution ("AegisPay Global Clearing", `seed=42`, 6 ISO-4217 currencies). No employer or client code, schemas or data are used.
>
> **How to read this document:** sections 1-6 describe what the code in `src/lakectl/` does today. Anything that is a design target and is *not* implemented is in section 7 and labelled **Target design (not implemented)**.

---

## 1. Problem Statement & Design Axioms

Payment platforms rarely fail inside a single batch transformation; they fail at the **seams between systems**. Four failure modes drive this design:

1. **Silent schema and PII drift at ingress.** A producer renames a field, or emits an unmasked 16-digit card number into a topic, and either downstream jobs break or regulated data lands in storage.
2. **At-least-once replay and out-of-order arrival.** Retries replay messages while cross-region packets arrive minutes late. Grouping by processing time misstates cutoffs, and append-only sinks double-count settled notional.
3. **Small files and unversioned tables.** Micro-batches produce many small Parquet files, and in-place rewrites leave no way to read the table as it was.
4. **Retroactive dimensional corruption (the `SCD1` trap).** Joining history against a mutable `dim_merchant` applies *today's* risk tier (`HIGH_RISK`, 295 bps) to settlements executed when the merchant was `LOW` (180 bps).

### Three axioms the implementation holds to
- **Axiom 1: contracts and tokenization at the producer edge.** Every raw event is validated against a YAML contract and its PAN is HMAC-tokenized *before* it is published to the broker; rejects go to a redacted DLQ. Identifier fields are format-constrained so a card number cannot be stored in them, and the DLQs keep only values that fit those formats, so no raw PAN should reach the broker, the DLQs, Silver, Gold, telemetry or metadata. Scenario `S-07` is a heuristic backstop scan of 17 sinks, not a proof.
- **Axiom 2: event time and integer conservation.** Windowing uses event-time watermarks (`W = max(event_ts) - 120 s`), dedup is keyed on `payment_id`, and money is carried in integer minor units so that every event lands in exactly one bucket (verified by count) and the in-contract amounts conserve exactly per currency; events whose amount or currency is outside the contract carry no ledger amount and are counted separately.
- **Axiom 3: versioned tables and history-correct joins.** Silver commits as snapshots (an Iceberg-style layout, not Apache Iceberg) and merchant history is a valid-time SCD Type 2 dimension joined at `event_ts`.

---

## 2. End-to-End 5-Zone Architecture

Five left-to-right zones with a cross-cutting substrate. Only the solid path runs in `lakectl run`.

```mermaid
flowchart LR
    subgraph Z1["Zone 1: Synthetic source (seed=42)"]
        P1["Card-clearing event generator<br/>(raw PAN held in memory as the<br/>simulated external producer)"]
        P2["Reference data: 40-merchant change log<br/>+ 6-currency FX table (loaded, not streamed)"]
    end

    subgraph Z2["Zone 2: Producer edge"]
        REG["YAML contract gate<br/>(v1 before cutover, v2 after;<br/>BACKWARD check v1 to v2 / v3)"]
        TOK["HMAC-SHA256 PAN token<br/>+ IP subnet mask"]
        KFK["In-memory log (4 partitions)<br/>key = merchant_id, PAN-free records"]
    end

    subgraph Z3["Zone 3: Watermark engine"]
        DED["payment_id ledger + payload fingerprint<br/>(replay vs conflict, horizon eviction)"]
        WM["W = max(event_ts) - 120 s<br/>+ jump guard"]
        WIN["1m tumbling + 5m sliding state<br/>(sealed at watermark, digest-checked)"]
    end

    subgraph Z4["Zone 4: Silver (Iceberg-style)"]
        SLV[("silver_payments<br/>Parquet + JSON metadata<br/>6 micro-batch appends,<br/>additive schema evolution, compaction")]
    end

    subgraph Z5["Zone 5: Gold marts + SQL"]
        GLD["DuckDB marts (valid-time SCD2)<br/>gold_marts.duckdb"]
        TRN["sqlglot transpile + re-parse<br/>Snowflake | Databricks | BigQuery"]
    end

    DLQ[("warehouse/quarantine/*.jsonl<br/>contract, late, conflict, outlier<br/>(PAN-redacted)")]

    subgraph SUB["Cross-cutting"]
        CON["Conservation check<br/>(6 currencies, late-share <= 5%)"]
        TEL["JSON telemetry<br/>(counters, stage timings)"]
        REF["Reference only: dbt, Terraform,<br/>Airflow DAG, PySpark adapter"]
    end

    P1 --> REG
    REG -- "valid" --> TOK --> KFK --> DED --> WM --> WIN
    REG -- "breach" --> DLQ
    DED -- "conflict" --> DLQ
    WM -- "late > 120 s / outlier" --> DLQ
    WM -- "accepted rows" --> SLV
    SLV --> GLD
    P2 --> GLD
    GLD --> TRN
    SLV & DLQ & GLD -.-> CON
    CON -.-> TEL
```

---

## 3. Stream Semantics & Zero-Cent Conservation

### 3.1 Bounded out-of-orderness watermark

The engine is a *bounded out-of-orderness* watermark: it keeps one global maximum of the event times it has accepted and defines the watermark as a fixed delay behind it. It is evaluated per event, not per micro-batch.

$$M_i = \max_{k \le i} (\text{event\_ts}_k), \qquad W_i = M_i - 120\ \text{s}$$

For each event that passed the contract gate, `WatermarkEngine.process_event` decides in this order:

1. **Dedup by `payment_id`.** If the id is in the ledger and the SHA-256 fingerprint of the sanitized payload matches, the event is a `DUPLICATE_REPLAY` (dropped, counted). If the payload differs it is a `DUPLICATE_CONFLICT` and goes to its own DLQ bucket, never silently dropped. A second index of ids already committed to Silver survives ledger eviction, so a replay (or a changed re-send) beyond the horizon is still caught.
2. **Reference-clock ceiling and watermark-jump guard.** An event ahead of the reference clock plus 60 s is quarantined (`EVENT_TS_AHEAD_OF_CLOCK`) and can never move the watermark. Then an event more than 3,600 s ahead of the current maximum is held as a `WATERMARK_OUTLIER` (own DLQ bucket); automatic resync after repeated far-ahead events exists but is opt-in (`outlier_resync_after`, off by default). The clock ceiling is what stops a forged far-future timestamp; the jump guard covers leaps that stay inside the clock, for example when the data lags the clock by hours.
3. **Advance** `M` and `W`, seal windows whose end is at or before `W`, and evict dedup and window state that is older than the horizon.
4. **Late check.** `event_ts < W` (more than 120 s behind the maximum) is a late event, routed intact (PAN-redacted) to the late DLQ as `LATE_BEYOND_WATERMARK`, or as `REPLAY_OR_LATE_BEYOND_HORIZON` when it is older than the dedup horizon (it may already be in Silver, so a re-drive must dedupe against Silver). A lateness of exactly 120 s is still admitted.
5. **Accept.** The event enters its true event-time 1-minute tumbling window and the 5-minute sliding windows (1-minute slide), keyed by `(card_token, merchant_id, currency)`, and its row goes to Silver.

Window buckets are held in engine memory; sealed windows carry a state digest so `verify_closed_windows_immutable()` can prove they never changed (`S-05`). The persisted 1-minute velocity table `fct_fraud_velocity_1m` is computed by the Gold SQL from Silver, not exported from the engine.

**Edge plausibility.** Before the engine, the contract bounds `event_ts` to 2000-01-01..2100-01-01 and, against the processing clock (wall clock unless one is injected; never a record or event field), to at most 60 s in the future and 24 h in the past (`EVENT_TS_OUT_OF_RANGE`, `EVENT_TS_IMPLAUSIBLE`). `ContractGate(backfill_max_age_sec=...)` relaxes only the age bound for replaying old data; the future bound always applies. The engine's clock ceiling is the second layer and the jump guard the third (`S-13` exercises the edge bound, the ceiling and the jump guard separately, and shows the jump guard matters by running without it).

**Delivery semantics.** The log is at-least-once (replays are injected). The pipeline gives *idempotent processing*, not end-to-end exactly-once:
- Dedup state is bounded: ledger entries and closed windows are evicted once they are more than `watermark delay + 3,600 s` behind the newest event time. A replay older than that horizon is necessarily behind the watermark, so it is quarantined as late rather than re-accepted. This bound covers the streaming ledger and windows; the committed-id index (about 174 bytes per Silver row) and the in-memory DLQ lists grow with the run.
- Every Silver commit records a run id and batch index in the snapshot summary in the same metadata write as the data. A restarted run replays the deterministic stream to rebuild engine state (an O(n) replay of an in-memory broker) and skips batches that already committed (`S-14`).
- There is no durable broker and no cross-process lock.

### 3.2 Six-currency integer conservation

Amounts are integer minor units (`amount_minor`, capped at `10^10`). For every currency `c` in `{AED, EUR, GBP, INR, SGD, USD}` the reconciliation requires:

$$\sum \text{bronze}(c) = \sum \text{silver}(c) + \sum \text{replay}(c) + \sum \text{late DLQ}(c) + \sum \text{contract DLQ}(c) + \sum \text{conflict}(c) + \sum \text{outlier}(c)$$

and that Silver `CLEARED` notional equals the Gold `fct_clearing_settlements` notional, with zero duplicate `payment_id` rows in Gold. ("Bronze" is the raw synthetic event list; only positive integer amounts are counted.) Reconciliation also **fails if more than 5% of events land in the late DLQ**: a poisoned watermark conserves cents while stranding legitimate events, so conservation alone is blind to it.

---

## 4. Silver Storage Plane (Iceberg-style over PyArrow Parquet)

`IcebergTable` implements an Iceberg-style table in Python. It borrows the metadata vocabulary (`format-version: 2`, snapshots, `schemas`, `snapshot-log`, column ids) but it is not Apache Iceberg: there is no catalog, the partition spec is empty, and there are no delete files.

- **Additive schema evolution.** Schema 0 has nine columns (ids 1-9). Before the first schema-v2 batch the table adds `sca_3ds_status` (id 10) and `device_risk_score` (id 11) as schema 1: a metadata-only change, no Parquet rewrite. Older files read back as `NULL` for the new columns. Reads align columns by **name**; renames are not supported.
- **Snapshots and time travel.** Each micro-batch commits one `append` snapshot (6 for 5,000 events, with 3 on schema 0 and 3 on schema 1). `read_snapshot(snapshot_id)` or `lakectl time-travel --snapshot-id <id>` reads the table as of that snapshot using that snapshot's schema (`S-08`). Snapshot ids are `timestamp_ms * 1000 + sequence`, so they are run-specific.
- **Commits.** Data files and the per-snapshot manifest JSON are written first; the new `vN.metadata.json` is written to a temp file, fsynced and hard-linked into place, which is the compare-and-swap (`CommitConflictError` if another writer got there first). The `version-hint.text` is replaced atomically last and repaired on open (the highest valid metadata file wins; a truncated head file is moved aside as an aborted commit). Each metadata file carries the hash of the previous one, and each manifest and Parquet data file has a SHA-256 verified on read (`IntegrityError` family). If the hint records a version newer than any valid metadata file (the newest file corrupted or deleted) the open fails with `RollbackDetectedError` and the CLI offers `--accept-rollback`; the loss is undetectable if the hint is removed as well. Nothing is signed, so an attacker who can rewrite the whole warehouse consistently is not stopped. Table names are allow-listed.
- **Compaction.** `lakectl compact` rewrites all active files into the target number of files (default 1) as a `replace` snapshot and asserts that row count and the minor-unit sum are unchanged. For 5,000 events: `6 -> 1` files, 4,600 rows. Earlier snapshots stay readable (`S-09`).
- **Not implemented:** snapshot expiry and orphan-file cleanup, merge-on-read, partitioning (specs are empty), a catalog, and any proof that concurrent readers never see a partial write.

---

## 5. Valid-time SCD2 Marts & Multi-Dialect SQL

The marts are five DuckDB models embedded in `src/lakectl/marts.py` and built over the Silver snapshot plus reference data: `dim_merchant_scd2`, `int_payments_pit_enriched`, `fct_clearing_settlements`, `fct_fraud_velocity_1m`, `mart_psd3_liquidity_exposure`. For the standard run they hold 52, 4,600, 3,613, 4,600 and 306 rows.

The merchant dimension is **valid-time SCD Type 2**: each change-log row becomes a half-open interval `[valid_from, valid_to)`, with `valid_to` from `LEAD(effective_ts)` per merchant. There is no recorded-at (system-time) axis, so this is not bitemporal.

`int_payments_pit_enriched` joins each Silver payment to the merchant version valid at its `event_ts` (and to the FX rate valid on its date) with a **left join**; a payment with no merchant version is kept and flagged `attribution_status = 'UNATTRIBUTED'`. In the synthetic data, 12 merchants (`M-001`..`M-012`) move from `LOW`/180 bps to `HIGH_RISK`/295 bps at `2026-06-01T03:00:00Z`:
- A pinned `M-001` settlement at `2026-06-01T01:30:00Z` matches `[2026-01-01, 2026-06-01T03:00Z)` -> `LOW`, 180 bps.
- A pinned `M-001` settlement at `2026-06-01T04:15:00Z` matches `[2026-06-01T03:00Z, NULL)` -> `HIGH_RISK`, 295 bps (`S-10`).

Money math is integer half-up: fee `= (amount_minor * mdr_bps + 5000) // 10000`; FX uses integer micro-rates, `(amount_minor * rate_micros + 500000) // 1000000`, into `amount_usd_minor` and `amount_eur_minor`.

`lakectl transpile` takes those same five DuckDB models, transpiles them with `sqlglot` to **Snowflake**, **Databricks** and **BigQuery**, and re-parses the output in the target dialect (`ast_valid`). That proves the SQL parses; it does not execute it on any warehouse or prove equal results. (The CLI accepts `--dialect all`.)

The models under `dbt/` are a separate, **non-executed** implementation that has diverged from these marts (different source tables, float division, `INNER JOIN` on FX, FX matched on currency only). Parity between the dbt SQL and the tested DuckDB marts is not claimed.

---

## 6. Chaos Evaluation Gate (`S-01`..`S-14`)

`lakectl eval` runs 14 deterministic scenarios. It is wired into the GitHub Actions workflow (`.github/workflows/ci.yml`) together with `pytest`.

| Scenario | Subsystem exercised | Verified invariant |
|---|---|---|
| **`S-01`, `S-02`** | Contract registry | `v1 -> v2` additive evolution passes; the `v3` fixture (rename `amount_minor` -> `amount_cents`, drop `corridor`) is rejected with explicit violations |
| **`S-03`** | Contract gate and DLQ | Poison pills (amount 0, empty merchant id, bad status, too-short PAN) are all quarantined, 50 of 50, with no crash |
| **`S-04`, `S-05`** | Watermark engine | Events 65-110 s behind the maximum land in their true window (400/400); events more than 120 s late go to the late DLQ (100) and sealed windows never change |
| **`S-06`** | Dedup ledger | 250 replays are suppressed and Silver has 0 duplicate `payment_id`s |
| **`S-07`** | PII | No PAN found by a heuristic scan of 17 sinks (broker, four DLQs, Silver, five Gold tables, telemetry, run manifest, Iceberg-style metadata, quarantine files) plus file and directory names; files that cannot be scanned (archives) fail the scenario; all tokens are `tok_<32 hex>` |
| **`S-08`, `S-09`** | Silver snapshots | Time travel restores the exact pre-evolution rows and columns; compaction `6 -> 1` with 0 row or minor-unit change and a `replace` snapshot |
| **`S-10`, `S-11`** | Gold marts | Point-in-time SCD2 attribution is exact for the pinned payments and 0 evolving-merchant rows are misattributed; 0 cent drift across 6 currencies |
| **`S-12`** | `sqlglot` | `3/3` dialects transpile and re-parse |
| **`S-13`** | Adversarial timestamps | A forged far-future event cannot strand legitimate events: the edge bound, the engine's clock ceiling, and (with data lagging the clock) the jump guard each hold on their own, and removing the jump guard strands events |
| **`S-14`** | Crash and restart | A simulated crash between the Silver commit and the offset commit, then restart, leaves 0 duplicate rows |

---

## 7. Target Design (not implemented): Production Cloud Mapping

Nothing in this section runs in the repository. The Terraform under `infra/terraform/` provisions a subset (see `docs/LLD.md` section 6) and is only validated in CI, never applied. The table shows how each local part would map to managed services.

| Layer | Local reference (`lakectl`) | AWS (conceptually similar) | Databricks (conceptually similar) |
|---|---|---|---|
| Broker and schemas | In-memory log + YAML contract gate | Amazon MSK (the Terraform uses MSK Serverless with IAM auth) + Glue Schema Registry | Kafka / Confluent source + schema registry |
| Stream compute and watermarks | `WatermarkEngine` (120 s bounded out-of-orderness); `adapters/spark_streaming.py` test double | EMR Serverless Spark or Managed Service for Apache Flink | Structured Streaming (`withWatermark`) / DLT |
| Table format | Iceberg-style layout over Parquet | Iceberg on S3 registered in the Glue Data Catalog (the Terraform's two Glue tables are Hive-serde definitions with Iceberg-style parameters and no `open_table_format_input`, so they are not real Iceberg registrations) | Unity Catalog managed tables (the Terraform defines a Delta table with Liquid Clustering) |
| Serving and governance | DuckDB marts + `sqlglot` transpile | Athena v3 + IAM roles (in the Terraform) | Databricks SQL + Unity Catalog row filters and column masks (in the Terraform) |

A Google Cloud mapping (Pub/Sub, Dataflow, BigQuery, BigLake) is in `docs/TOPICS.md`; it is a design aid, not a deployment.
