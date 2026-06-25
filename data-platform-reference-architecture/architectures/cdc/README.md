# Change Data Capture Architecture

> Log-based CDC from OLTP databases into the lakehouse: Debezium reads the WAL/binlog, Kafka carries ordered change events, and Spark Structured Streaming applies them with `MERGE INTO` against Iceberg — sub-5s freshness, no polling, deletes included.

---

## Problem Statement

A company runs ~50 OLTP databases behind microservices (Postgres 14, MySQL 8, a few Oracle 19c instances) and needs that data in the lakehouse, the warehouse, a search index, and a cache — fresh, correct, and including deletes. The three approaches that don't work at scale:

- **Polling on `updated_at`** issues `WHERE updated_at > :last_run` every few minutes. On a 600M-row `orders` table that's a 40–60s index range scan competing with production traffic; DBAs see the sync service in `pg_stat_activity` as the top query by buffer reads. It also **cannot see hard deletes** — a row removed in Postgres lingers forever downstream, which breaks GDPR erasure and inflates every aggregate. Two updates between polls collapse into one event, destroying SCD-2 history.
- **Dual-write from the app** (write the DB, then publish to Kafka) has no shared transaction. The DB commit succeeds, the broker publish fails on a transient timeout, and the two stores diverge permanently with no detector. The outbox pattern fixes atomicity but still needs *something* to read the outbox table — which is CDC.
- **Per-consumer point-to-point sync** means 50 sources × 4 targets = 200 bespoke pipelines, each reinventing ordering, retries, and schema handling. That's where 30–40% of data-engineering capacity quietly goes.

CDC solves all three: read the database's own replication log (Postgres WAL via `pgoutput`, MySQL row-based binlog, Oracle redo via LogMiner/XStream), turn each committed change into an ordered event keyed by primary key, and fan it out once to many consumers. Capture cost is the replication-slot read the database already does for its physical replicas — effectively free on the query engine.

---

## Requirements

### Functional

| Requirement | Detail |
|-------------|--------|
| Log-based capture | Read WAL/binlog/redo — no query load on the source engine |
| Full DML coverage | INSERT / UPDATE / DELETE / TRUNCATE, with `before` and `after` images |
| Tombstone semantics | Deletes emitted as a change record + a null-value tombstone for log compaction |
| Per-key ordering | Total order per primary key, preserved end to end |
| Initial snapshot | Consistent backfill of existing rows, then seamless cut-over to streaming |
| Schema evolution | Additive column changes flow through without consumer redeploys |
| Multi-target fan-out | One capture → Iceberg, Snowflake, OpenSearch, Redis invalidation |
| Convergent apply | Downstream tables converge to source state with no duplicate rows |
| PII handling | Field-level tokenization before the event leaves the trust boundary |

### Non-Functional

| Category | Target | Rationale |
|----------|--------|-----------|
| Capture lag (source → Kafka) | p99 < 2 s | Downstream freshness SLA |
| Apply lag (Kafka → Iceberg) | p95 < 5 s | Analyst/feature freshness |
| Sustained throughput | 100K changes/s; 300K/s burst | Peak OLTP write rate |
| Source overhead | < 1% extra CPU, no slot-induced WAL bloat | Cannot touch prod OLTP |
| Availability | 99.95% capture uptime | Replication-slot continuity |
| Durability | Zero loss across connector/worker restart | Financial + audit correctness |
| Snapshot time | < 4 h for a 600M-row table | New-consumer onboarding |
| Schema-change blast radius | Additive DDL = zero data-eng tickets | DBA self-service |

---

## Architecture Diagram

```mermaid
flowchart LR
    subgraph SRC["Source OLTP"]
        PG[("Postgres 14<br/>WAL · pgoutput slot")]
        MY[("MySQL 8<br/>row binlog · GTID")]
        OR[("Oracle 19c<br/>redo · LogMiner")]
    end

    subgraph CAP["Capture · Debezium on Kafka Connect"]
        DPG["PG connector<br/>slot + publication"]
        DMY["MySQL connector<br/>binlog client"]
        DOR["Oracle connector<br/>LogMiner"]
        SNAP["incremental snapshot<br/>(signal table)"]
    end

    SR[["Schema Registry<br/>Avro · BACKWARD_TRANSITIVE"]]

    subgraph KAFKA["Kafka — ordered, durable, replayable"]
        T1["srv.inventory.orders<br/>key = PK · hash partitioned"]
        T2["srv.inventory.customers"]
        DLQ["dlq.cdc.*"]
    end

    subgraph APPLY["Apply · Spark Structured Streaming"]
        SMT["unwrap envelope<br/>(ExtractNewRecordState)"]
        DEDUP["collapse batch<br/>latest LSN per PK"]
        MERGE["foreachBatch<br/>MERGE INTO"]
    end

    subgraph SINKS["Sinks"]
        ICE[("Iceberg on S3<br/>v2 merge-on-read")]
        SNOW[("Snowflake<br/>Snowpipe Streaming")]
        OS[("OpenSearch")]
        RDS["Redis invalidation"]
    end

    OBS["lag exporter · DLQ alerts · OpenLineage"]

    PG --> DPG --> SNAP
    MY --> DMY
    OR --> DOR
    DPG -->|register| SR
    SNAP --> T1
    DMY --> T1
    DOR --> T2
    DPG -.bad payload.-> DLQ
    T1 --> SMT --> DEDUP --> MERGE --> ICE
    MERGE --> SNOW
    T1 --> OS
    T1 --> RDS
    KAFKA -.metrics.-> OBS
    APPLY -.lineage.-> OBS
```

The shape that matters: **capture is single-writer per source, the bus is the ordering + durability + replay layer, and apply is idempotent.** Everything hard about CDC lives at the two seams — snapshot↔streaming cut-over, and at-least-once delivery → exactly-once convergence.

---

## Data Flow

1. **Slot/log setup.** Postgres: `wal_level=logical`, a logical replication slot, and `CREATE PUBLICATION dbz_pub FOR ALL TABLES`; Debezium's `pgoutput` plugin streams decoded changes. MySQL: `binlog_format=ROW`, `binlog_row_image=FULL`, `gtid_mode=ON`. Oracle: supplemental log data + a LogMiner/XStream user.
2. **Initial snapshot.** First start runs an **incremental snapshot** (watermark-based, chunked via a `signal` table) so it does not hold a long table lock. Snapshot chunks and live log events interleave correctly using low/high watermarks — the source keeps taking writes the whole time, and the snapshot resumes from its last chunk after a restart.
3. **Envelope to Kafka.** Each change becomes a Debezium envelope (`op` = c/u/d/r, `before`, `after`, `source` block carrying LSN/SCN + commit timestamp). It's Avro-serialized against Schema Registry and published to `serverName.schema.table`, **keyed by primary key** so every change for a row lands on the same partition → per-key order preserved.
4. **Tombstones.** A delete emits the change event *plus* a null-value record on the same key, so Kafka log compaction can physically drop the key once consumers have read it.
5. **Unwrap + collapse.** Spark reads the topic, applies `ExtractNewRecordState` (or unwraps in-job) to flatten the envelope, then collapses the micro-batch to the latest row per key by `source.lsn` (highest wins). Restarts and consumer-group rebalances make delivery at-least-once, so this de-dup is mandatory, not optional.
6. **MERGE apply.** Inside `foreachBatch`, `MERGE INTO` the Iceberg target on PK: matched-and-`op=d` → `DELETE`, matched → `UPDATE SET *`, not-matched → `INSERT *`. The apply is idempotent and convergent regardless of duplicates or replays.
7. **Checkpoint ordering.** Structured Streaming commits Kafka offsets to its checkpoint *after* the Iceberg snapshot commits. A crash replays the last batch and the `MERGE` reconverges — exactly-once *effect* on top of at-least-once transport. I don't claim exactly-once delivery; I claim convergence and prove it with a parity job.
8. **Fan-out.** The same topic independently drives Snowpipe Streaming, an OpenSearch sink, and Redis key invalidation. Each consumer group tracks its own offset; a slow sink can't back-pressure the others.
9. **Schema change.** A DBA adds a nullable column. The connector emits a new Avro schema; Registry enforces `BACKWARD_TRANSITIVE`; records carry the new schema ID. Iceberg `MERGE` with `spark.databricks.delta.schema.autoMerge`/Iceberg schema-merge adds the column. No consumer redeploy.

---

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Replication slot / binlog / redo | Source of truth for changes | DBA + platform | Postgres `pgoutput`, MySQL binlog, Oracle LogMiner |
| Debezium connector | Decode log → ordered envelopes | Platform / DE | Debezium 2.x on Kafka Connect 3.x |
| Incremental snapshot | Lock-free backfill + cut-over | Platform / DE | Debezium signal table, watermarking |
| Schema Registry | Schema ID + compatibility gate | Platform | Confluent / Apicurio, Avro |
| Kafka | Ordering, durability, replay, fan-out | Platform | Apache Kafka 3.x, RF=3, compaction + retention |
| Apply job | Collapse + idempotent `MERGE` | DE | Spark Structured Streaming 3.5 |
| Iceberg tables | Lakehouse target, time travel | DE / domain | Iceberg v2 MoR on S3 + Glue/REST catalog |
| Lag exporter | Capture & consumer lag SLO | Platform / SRE | JMX → Prometheus, `MilliSecondsBehindSource` |
| DLQ + replay | Poison-pill isolation, offset rewind | DE on-call | Connect DLQ topic, `kafka-consumer-groups` reset |

---

## Technology Choices

**Debezium over a managed CDC SaaS (Fivetran/Airbyte) or app-level outbox.** Debezium gives row-level `before`/`after`, true log positions (LSN/SCN) needed for de-dup, incremental snapshots, and runs inside the Kafka Connect we already operate. Managed SaaS is fine for low-volume warehouse loads but bills per million-rows-modified and hides the log position you need for exactly-once into a lakehouse. We keep the outbox pattern available where we want app-defined event payloads rather than raw table images — Debezium reads the outbox table the same way.

**Kafka as the bus, not connector→sink directly.** Kafka decouples capture cadence from apply cadence, gives replay (re-derive a sink by resetting its offset), and lets N consumers fan out from one capture. Connect-straight-to-sink couples a slow Snowflake load to binlog read position and risks slot/WAL bloat.

**Spark `MERGE INTO` Iceberg over Flink or Hudi DeltaStreamer.** We already run Spark/EMR for the rest of the lakehouse (see [lakehouse](../lakehouse/README.md)); `MERGE` is exactly the upsert+delete primitive CDC needs, and Iceberg v2 merge-on-read keeps write amplification low for high-churn tables. Flink CDC is a strong alternative when sub-second per-row apply matters; we reject it here to avoid running a second stream engine for a 5s SLA. Hudi is viable but Iceberg's catalog and engine-neutrality won the platform bet.

**Avro + Schema Registry over JSON.** Compact, schema-ID-tagged, and `BACKWARD_TRANSITIVE` compatibility turns "DBA added a column" from an incident into a no-op. JSON CDC events are 3–5× larger and have no compatibility gate.

**Iceberg v2 merge-on-read over copy-on-write** for high-churn tables — CDC means many small updates; CoW would rewrite whole files per micro-batch. We schedule compaction to keep read-side small-file count bounded (see [Cost](#cost-considerations)).

---

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Log-based capture | ~0 query load, sees deletes, true ordering | Couples to DB internals (slot, binlog retention, Oracle redo licensing) |
| Kafka in the middle | Replay, fan-out, decoupled cadence | One more distributed system; topic-per-table sprawl |
| Per-key partitioning for order | Correct SCD-2 / audit history | Hot keys skew partitions; no cross-table order |
| Merge-on-read Iceberg | Cheap writes for high churn | Read amplification until compaction runs |
| At-least-once + idempotent MERGE | Simpler than XA exactly-once transport | Every consumer must be idempotent; append-only sinks need explicit de-dup |
| Incremental snapshot | No long lock, resumable | Snapshot+stream interleave is subtle; signal-table dependency |
| Avro + Registry | Safe additive evolution | Rename/drop/type-narrow still need a coordinated migration |

---

## Failure Modes

| Failure | Detection signal | Mitigation |
|---------|------------------|------------|
| **Replication slot grows, WAL fills disk** (connector down, slot still pinned) | `pg_replication_slots.confirmed_flush_lsn` stalls; data dir disk climbs; eventual source-side write failures | Alert on slot retained-bytes at 10 GB; `max_slot_wal_keep_size` cap; restart connector before disk fills; never leave a dead slot pinned |
| **Snapshot never finishes / re-snapshots on restart** | `snapshot in progress` for hours; offset topic shows no streaming position | Use incremental (chunked) snapshot; persist Connect offsets to a replicated topic; resume from last chunk, not zero |
| **Out-of-order apply, SCD-2 corruption** | Downstream row reflects an older value; history non-monotonic | Topic key must be PK; collapse/order on `source.lsn`; never repartition a CDC topic by anything but key |
| **Poison-pill event blocks the partition** | Connect task `FAILED`; lag on one partition only; `RecordTooLargeException` / deser stack trace | `errors.tolerance=all` → `dlq.cdc.*`; for oversized `bytea`/blob, `column.exclude.list` and sync the blob via S3 reference |
| **Incompatible schema change** (column dropped/retyped) | Registry rejects with HTTP 409; connector task fails on serialize | Gate DDL through Registry compat in migration CI; for breaking changes do expand-contract (add nullable → backfill → migrate → drop) |
| **MySQL binlog purged before consumed** (`binlog_expire_logs_seconds` too low) | `Could not find first log file name in binary log index` | Set retention > worst-case connector downtime; on loss, re-snapshot affected tables |
| **MySQL failover invalidates binlog position** | `could not find binlog position` after replica promotion | Mandate GTID mode — positions are server-UUID + seq, stable across failover |
| **Duplicate rows in Iceberg after restart** | Row count > source; same PK twice | Bug in apply — `MERGE` must key on PK and collapse batch to latest LSN; standing parity check catches it |
| **Hot-partition lag** | One partition's consumer lag dominates p99 | Salt the hot key (composite PK) or split the table topic; accept relaxed cross-shard order |

A standing **row-count + checksum parity** job (sample PKs, compare source vs Iceberg) is the backstop that catches silent divergence the metrics miss.

---

## Scaling Strategy

**Horizontal (capture).** Kafka Connect distributed mode spreads connectors/tasks across workers; add workers and the cluster rebalances. One connector still reads one slot single-threaded — scale *across* tables/databases, not within one high-write table. A table doing 80K writes/s is bounded by log decode throughput; isolate it onto its own connector and worker.

**Horizontal (bus).** Topic partition count sets max consumer parallelism: `partitions ≈ ceil(peak_throughput / per_partition_consumer_rate)`; we run high-churn tables at 24–48 partitions. Partition count is a one-way door for ordering — repartitioning reshuffles keys and breaks per-key order, so size it up front.

**Horizontal (apply).** Spark executors scale to partition count; `maxOffsetsPerTrigger` bounds micro-batch size to keep `MERGE` batches predictable and avoid OOM on a burst. `spark.sql.shuffle.partitions` is tuned to batch size so the collapse shuffle stays in memory. Iceberg write parallelism is bounded by target file size, not executor count.

**Vertical.** Connect workers want heap for the binlog buffer and offset cache (8–16 GB). Apply executors want enough memory that the per-batch dedup/collapse shuffle doesn't spill.

**Organizational.** Capture, Registry, and Kafka are a **platform team** product with a self-service connector onboarding template (slot + publication + topic naming + DLQ + lag dashboard wired in). Domain teams own their Iceberg targets and apply jobs. Schema-compatibility policy is the contract that lets DBAs ship additive DDL without a data-eng ticket — the real scaling lever past ~20 sources. See [data-mesh](../data-mesh/README.md) for the product-ownership model.

---

## Cost Considerations

- **Small-file blast from MoR.** High-churn CDC writes many tiny data and position-delete files per micro-batch. Without compaction, S3 GET count and query planning time explode. Run Iceberg `rewrite_data_files` + `rewrite_position_delete_files` on a schedule (hourly for hot tables) targeting 256–512 MB files, and `expire_snapshots` so time-travel retention doesn't grow storage unbounded.
- **Kafka retention.** Use **log compaction** on CDC topics (keep latest per key) plus a bounded time retention sized to worst-case consumer downtime — not infinite. Infinite retention on 50 tables is a quiet six-figure storage line; 3 days for low-value tables, 30 for financial.
- **Capture is mostly idle-cost.** Decode + serialize is cheap; the spend is Kafka storage + Iceberg compaction compute + warehouse load. Push transforms (PII mask, collapse) into the Spark apply rather than paying for a separate Flink cluster 24/7.
- **Snowflake load.** Snowpipe Streaming bills on ingest — route only tables that need warehouse freshness; let everything else land in Iceberg and be queried in place.
- **Egress.** Keep Kafka, Connect, Spark, and S3 in one region and AZ-aware to avoid cross-AZ transfer on the high-volume CDC stream.

---

## Operational Considerations

**SLOs.** Capture lag p99 < 2 s (financial), < 30 s (analytics); apply lag p95 < 5 s; parity-check divergence = 0 rows; DLQ depth = 0 (any nonzero pages). Primary signal is Debezium's `MilliSecondsBehindSource` plus per-partition consumer-group lag.

**Runbooks.**
- *Lag spike:* split capture vs apply vs hot-partition using per-partition lag. Capture-side → check source log generation rate and slot health; apply-side → check `MERGE` batch size and compaction backlog.
- *Slot bloat (page-1 sev):* check `pg_replication_slots` retained bytes; if the connector is dead and disk is threatened, restart it; only drop a slot as a last resort and re-snapshot the tables it fed.
- *DLQ nonzero:* inspect failed record + headers, fix the mapping/schema, replay the DLQ offset range.
- *Re-derive a sink:* reset that consumer group's offsets to earliest and let the idempotent `MERGE` rebuild — no source impact.

**On-call.** Platform owns capture + Kafka + Registry; domain DE owns apply + targets. The platform ships lag/DLQ/parity dashboards as part of onboarding so every new source is observable on day one. Alerting and lineage tie into the shared [observability](../observability/README.md) stack; PII tokenization config is reviewed under [governance](../governance/README.md).

---

## Alternative Designs

| Alternative | When it wins | Why not the default here |
|-------------|--------------|--------------------------|
| **Flink CDC (source → Flink → sink)** | Sub-second per-row apply, rich streaming joins/enrichment | Adds a second stream engine for a 5s SLA we hit with Spark; ops overhead |
| **Managed SaaS (Fivetran/Airbyte)** | Few sources, warehouse-only target, small team | Per-row billing at 100K/s; hides log position needed for lakehouse convergence |
| **Trigger-based CDC** | Legacy DB with no WAL/binlog access | 8–15% throughput hit at 50K TPS — triggers run inside the txn path |
| **Polling / timestamp ETL on replicas** | Tiny tables, no deletes, batch freshness OK, no log access | No deletes, source query load, lost intermediate updates |
| **Application outbox + Debezium** | App owns the event contract, event-sourced services | Requires app changes per service; we still run Debezium under it |
| **Direct Connect→Iceberg sink** | Single sink, no replay/fan-out needs | Loses replay + multi-consumer fan-out; couples slot read to sink speed |

For warehouse-native MERGE on the same change streams, see [real-time-analytics](../real-time-analytics/README.md); for the streaming-engine choice generally, [streaming](../streaming/README.md).

---

## Interview Discussion Notes

How I'd frame this for a CTO:

- **Lead with the failure of the obvious approach.** "Polling can't see deletes and loads your prod DB; dual-write has no shared transaction and diverges silently. CDC reads the log the database already writes for its own replicas." That one line justifies the whole design.
- **Name the two hard seams, because that's where senior judgment shows.** (1) Snapshot→streaming cut-over — solved with incremental, watermarked snapshots so there's no table lock and it resumes mid-chunk. (2) At-least-once transport → exactly-once *effect* — solved by keying on PK, collapsing on LSN/SCN, and idempotent `MERGE INTO`. I claim convergence, not exactly-once delivery, and I can prove it with a parity job.
- **Be specific about the scariest operational risk:** a stuck replication slot filling the source's disk and taking prod read-only. "We cap `max_slot_wal_keep_size`, alert on retained bytes, and never leave a dead slot pinned." That detail signals real production scars.
- **No primary key, no CDC.** Without a PK, updates/deletes can't be keyed for ordering and every change becomes an INSERT downstream. Policy: a surrogate key before onboarding; query-based ETL only as a documented fallback.
- **Ordering is a one-way door.** Partition by PK from day one and size for peak — repartitioning later reshuffles keys and breaks the per-key order that SCD-2 and audit depend on.
- **Cost story in one breath:** capture is nearly free; the spend is Kafka retention and Iceberg compaction. Compaction + log compaction + bounded retention are the levers — show the small-file problem MoR creates and how you contain it.
- **What I'd build first:** one connector, one topic, one `MERGE` job, a lag dashboard, and a parity check — then templatize onboarding so adding source #21 is a config PR, not a project.
