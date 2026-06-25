# Real-Time Streaming Platform

> Event-time stream processing on Kafka + Flink with exactly-once sinks, watermark-driven correctness, and replay as a first-class operation — the backbone for sub-second operational decisions.

---

## Problem Statement

Batch pipelines answer "what happened yesterday." A growing class of decisions cannot wait that long: card-not-present fraud scoring, dynamic pricing, inventory-aware checkout, real-time personalization, and alerting on degrading SLAs. These need a fact within seconds of it occurring, computed correctly even when events arrive late and out of order.

The naive alternatives fail in predictable ways:

- **Point-to-point sprawl.** Twelve consumers each poll the same OLTP database on their own cron. Primary CPU spikes during business hours; one team's backfill takes down checkout for everyone. There is no shared, replayable history.
- **At-least-once double counting.** A hand-rolled Kafka consumer commits offsets before writing to the sink. A rebalance mid-batch replays the uncommitted window, and the revenue dashboard double-counts every deployment.
- **Wall-clock aggregation.** Aggregating on the time the event was *received* rather than when it *occurred* silently corrupts every windowed metric. A mobile client buffering offline for 90 seconds lands its events in the wrong minute bucket, and nobody notices until finance reconciles.
- **State that doesn't fit.** Sessionization and dedup windows need gigabytes of keyed state. A stateless microservice doing this against a database issues one query per event; at 100K events/s the database is the bottleneck and the latency target is gone.

The streaming platform exists to make freshness, correctness, and replayability properties of the *platform* rather than something each team reinvents. It is the producer-side complement to the consumer-side [CDC pattern](../cdc/) (which captures database changes into the same bus) and feeds the query-side [real-time analytics pattern](../real-time-analytics/).

---

## Requirements

### Functional

| Requirement | Detail |
|-------------|--------|
| Event ingest | Multi-topic Kafka, schema-validated at produce time, ordered within partition by entity key |
| Exactly-once sinks | No duplicates in lake/operational sinks across restarts, rebalances, and savepoint upgrades |
| Stateful operators | Tumbling/sliding/session windows, interval joins, keyed dedup over a 24h window |
| Event-time correctness | Watermarks with bounded out-of-orderness; late events routed, not silently dropped |
| Schema evolution | Backward/forward compatibility enforced by registry; producers fail closed on incompatible change |
| Poison-pill isolation | A single bad record on a partition must never block progress for the rest of that partition |
| Multi-sink fan-out | One job writes Iceberg (lake), DynamoDB (operational), and a derived Kafka topic |
| Replay | Reprocess any retained window by resetting offsets / restoring from savepoint |

### Non-Functional

| Category | Target | Rationale |
|----------|--------|-----------|
| Throughput | 1M events/s sustained, 3M peak | Promo/flash-sale bursts; headroom for backfill |
| End-to-end latency | p99 < 500 ms source → sink; < 150 ms for fraud tier | Inline scoring before checkout completes |
| Consumer lag | < 10 s steady-state on critical topics | Operational freshness contract |
| Availability | 99.95% job uptime (≈4.4 h/yr) | Business-critical event flow |
| Ordering | Per-partition strict; per-key total via key-partitioning | CDC and audit correctness |
| Durability | Zero loss on single-broker failure (RF=3, `min.insync.replicas=2`) | Financial/audit events |
| Retention | 7 d hot (Kafka), tiered to S3 beyond; 90 d replay window | Replay + reprocessing on logic changes |
| Recovery | RTO < 5 min, RPO = 0 within hot retention | Savepoint + offset restore |

---

## Architecture Diagram

```mermaid
flowchart LR
    subgraph Prod["Producers"]
        APP[App / Mobile SDK<br/>idempotent producer]
        SVC[Microservices]
        CDCIN[CDC connectors<br/>Debezium → see ../cdc]
    end

    subgraph Bus["Apache Kafka — event log"]
        SR[[Schema Registry<br/>Avro / Protobuf]]
        RAW(("raw.* topics<br/>RF=3, key=entity_id"))
        DLQ(("dlq.* topics"))
        TIER[(Tiered storage → S3)]
    end

    subgraph Flink["Apache Flink — event-time job"]
        SRC[Kafka source<br/>+ watermark / idleness]
        VAL[Deserialize + validate<br/>bad record → DLQ]
        DEDUP[Keyed dedup<br/>RocksDB + TTL 24h]
        ENR[Async enrich<br/>AsyncIO → Redis]
        WIN[Windowed agg / interval join<br/>session + tumbling]
        LATE{{Late side-output}}
        CKPT[(Checkpoint / savepoint → S3<br/>incremental RocksDB)]
    end

    subgraph Sinks["Sinks — exactly-once"]
        ICE[(Iceberg on S3<br/>2-phase commit)]
        DDB[(DynamoDB<br/>idempotent by event_id)]
        DER(("derived.* Kafka"))
        OLAP[(Druid / ClickHouse<br/>see ../real-time-analytics)]
    end

    APP & SVC & CDCIN --> SR --> RAW
    SR -. incompatible .-> DLQ
    RAW --> SRC --> VAL
    VAL -- poison pill --> DLQ
    VAL --> DEDUP --> ENR --> WIN
    WIN -- on-time --> ICE & DDB & DER & OLAP
    WIN -- beyond watermark --> LATE
    LATE --> DER
    Flink -.-> CKPT
    RAW -. age out .-> TIER
```

The shape that matters: **a single durable log (Kafka) decouples producers from a stateful event-time processor (Flink), which fans out to exactly-once sinks, with two escape valves — a DLQ for bad data and a late side-output for out-of-order data.** Correctness lives in the watermark + checkpoint machinery, not in the consumers.

---

## Data Flow

1. **Produce.** Clients serialize with the Confluent Avro serializer; the schema ID is embedded in each message. Producers set `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`. Partition key is `entity_id` (user, account, device) so all events for an entity land on one partition in order.
2. **Schema gate.** The registry rejects incompatible schemas at produce time (`auto.register.schemas=false` in prod; schemas promoted via CI). A producer pushing a breaking change fails fast rather than poisoning consumers downstream.
3. **Source + watermark.** The Flink Kafka source emits a `BoundedOutOfOrderness` watermark on `event_timestamp` with `maxOutOfOrderliness=30s`, and crucially `withIdleness(30s)` so low-traffic partitions don't stall the global watermark.
4. **Validate.** Deserialization and business validation run in one operator wrapped in try/catch. Any failure produces a DLQ record carrying the raw bytes, topic/partition/offset, exception, and timestamp — the partition keeps moving.
5. **Dedup.** A keyed `MapState<event_id, Boolean>` in RocksDB with a 24 h state TTL drops replays (e.g. producer retries after a network blip). This is application-level idempotency on top of producer idempotency, which only covers a single producer session.
6. **Enrich.** `RichAsyncFunction` issues non-blocking Redis lookups for entity attributes (tier, consent, geo). Async I/O with a capacity of 100 in-flight keeps the operator from blocking the pipeline on tail-latency lookups. Redis is warmed every 15 min from the [lakehouse](../lakehouse/) silver tables.
7. **Aggregate / join.** Session windows (30-min gap) for behavior, tumbling 1-min windows for metrics, interval joins for stream-stream correlation. Keyed state is RocksDB-backed and checkpointed.
8. **Checkpoint.** Every 60 s, incremental RocksDB checkpoints flush only changed SST files to S3 (`state.backend.incremental=true`). This is what makes 200 GB of state checkpointable in seconds rather than minutes.
9. **Fan-out, exactly-once.** The Iceberg sink uses two-phase commit aligned to Flink checkpoints: data files are staged at pre-commit, the Iceberg snapshot is committed only on checkpoint success. DynamoDB writes are idempotent (PK = `event_id`). Derived Kafka uses the transactional producer.
10. **Late data.** Events past the watermark hit the side-output, get written to a `derived.late` topic, and a correction job applies incremental adjustments to affected windows. Real-time OLAP results are tagged `preliminary` until the window closes + correction grace, then `final`.
11. **Lag + autoscale.** Burrow tracks per-group, per-partition lag. Lag > 30 s scales Flink task managers via the Kubernetes Operator's reactive mode; lag > 5 min pages.

---

## Component Explanation

| Component | Role | Ownership | Key Tech |
|-----------|------|-----------|----------|
| Event log | Durable, ordered, replayable pub/sub | Platform / SRE | Apache Kafka (Confluent Cloud), RF=3, tiered storage |
| Schema Registry | Compatibility enforcement, schema-by-ID | Platform | Confluent Schema Registry, Avro/Protobuf |
| Stream processor | Stateful event-time computation | Platform + domain jobs | Apache Flink 1.18, DataStream/Table API |
| State backend | State larger than heap, incremental checkpoints | Platform | RocksDB local NVMe + S3 checkpoints |
| Enrichment cache | Sub-ms dimension lookups | Domain team | Redis Cluster, warmed from silver |
| Lake sink | Exactly-once history | Platform | Flink Iceberg sink, 2-phase commit |
| Operational sink | Low-latency point reads | Domain team | DynamoDB, idempotent by `event_id` |
| OLAP sink | Sub-second analytical queries | Analytics team | Druid / ClickHouse → [real-time analytics](../real-time-analytics/) |
| DLQ pipeline | Poison-pill quarantine + replay | Domain on-call | `dlq.*` topics + reprocessing job |
| Lag monitor | Lag-based alert + autoscale signal | SRE | Burrow + Prometheus |
| Observability | End-to-end event tracing | Platform | OpenTelemetry → see [observability](../observability/) |

---

## Technology Choices

### Stream processor: Flink over Spark Structured Streaming and Kafka Streams

| Criterion | Apache Flink | Spark Structured Streaming | Kafka Streams |
|-----------|--------------|----------------------------|---------------|
| Latency model | Record-at-a-time | Micro-batch (≥100 ms trigger) | Record-at-a-time |
| Event-time / watermarks | Native, idleness-aware | Supported, less flexible | Manual |
| State | First-class, incremental RocksDB checkpoints | RDD/HDFS state, larger checkpoints | In-process RocksDB, partition-bound |
| Exactly-once sinks | Two-phase commit | Idempotent/transactional sinks | Kafka transactions |
| Scale ceiling | 100+ TM cluster | Spark cluster | One JVM group per partition set |
| Ops cost | Medium (dedicated cluster) | Low if Databricks already exists | Low (library) |

**Chosen: Flink** for the latency- and state-heavy tier. Record-at-a-time processing meets the 150 ms fraud SLA that Spark's micro-batch floor cannot; idleness-aware watermarks and incremental checkpoints are the two features that make uneven traffic and large state survivable. **Spark Structured Streaming** stays the right answer for pipelines already living in Databricks with > 500 ms tolerance — see [Alternative 1](#alternative-1-spark-structured-streaming-unified). **Kafka Streams** is reserved for simple per-service filter/enrich with no cross-stream joins.

### Bus: Kafka over Pulsar and Kinesis

**Chosen: Kafka / Confluent Cloud.** Widest client ecosystem, Schema Registry integration, retention-based replay, and managed brokers with tiered storage. **Pulsar** has cleaner multi-tenancy and geo-replication but a thinner ecosystem and more operators to learn. **Kinesis** was rejected: 1 MB/s per-shard ceiling, no consumer-group semantics, and a hard retention cap make complex multi-consumer replay impractical.

### State backend: RocksDB over heap

Session and 24 h dedup state exceeds JVM heap. RocksDB spills to local NVMe (10–100× heap) and, with incremental checkpoints, snapshots only changed SST files. The cost is ~2–5 ms per state access versus ~0.1 ms in-heap — acceptable above a ~50 ms processing budget, not below it. Pin stateful operators to NVMe-backed instances.

---

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Kafka as durable buffer | Producers/consumers fully decoupled; replay for free | Consumer lag is a new first-class failure mode to watch |
| Event-time + watermarks | Correct windows under out-of-order arrival | `maxOutOfOrderliness` adds deterministic latency before a window closes |
| Exactly-once two-phase commit | No double counting across failures | 10–15% throughput cost; sink must support transactions/idempotency |
| RocksDB large state | Sessionization without DB round-trips | Checkpoint sizing/timeout tuning; corruption risk on unclean shutdown |
| Incremental checkpoints | 200 GB state snapshotted in seconds | More S3 objects to manage; full recovery reads a chain of deltas |
| Partition-keyed ordering | Per-entity order guaranteed | Hot keys create partition skew; repartition is disruptive |
| Spot for stateless tier | 60–70% compute savings | Reclaim mid-checkpoint forces S3 fallback and short replay |

---

## Failure Modes

### 1. Consumer-lag spiral under load
**Signal.** Burrow lag crosses 30 s within ~2 min of a spike; `numRecordsInPerSecond` exceeds `numRecordsOutPerSecond` on the bottleneck operator. **Mitigation.** Reactive autoscaling adds task managers; verify the bottleneck isn't a single hot partition (skewed key). Provision critical pipelines for 3× steady-state. If a stateful operator is the bottleneck, the fix is repartitioning the key, not more slots.

### 2. Checkpoint timeout → restart loop
**Signal.** `numberOfFailedCheckpoints` increments 3× consecutively; checkpoint duration approaches the configured timeout. **Mitigation.** Confirm `state.backend.incremental=true`; raise timeout (e.g. 5 → 15 min); reduce state TTL if business rules allow; scale TM memory. Without idempotent sinks, a restart replays and duplicates — so this failure and exactly-once are coupled.

### 3. Idle-partition watermark stall
**Signal.** Watermark lags wall-clock by minutes while throughput looks healthy; heap climbs as windows never close → OOM. **Mitigation.** `WatermarkStrategy.withIdleness(Duration.ofSeconds(30))` so idle partitions stop holding back the global minimum. This is mandatory for any topic with uneven per-partition traffic.

### 4. Poison pill blocking a partition
**Signal.** Same task restarts repeatedly; one partition's lag diverges from its peers. **Mitigation.** Validation must catch deserialization/business errors per-record and route to DLQ — never throw and let the job die. As an emergency, advance the consumer group past the offset while the DLQ-routing fix ships, then replay the DLQ once corrected.

### 5. State corruption on spot reclaim
**Signal.** TM log shows `failed to restore from local state, falling back to checkpoint`. **Mitigation.** Designed path — Flink restores the last S3 checkpoint and replays the gap from Kafka (RPO=0 within hot retention). Session boundaries during replay may be approximate; analytics tolerates this, billing does not. Run billing/fraud tiers on on-demand instances.

### 6. Schema Registry outage
**Signal.** Producer error rate → 100%; topic ingest rate → 0; consumer lag goes flat (no new events). **Mitigation.** Clients cache schemas (`use.latest.version=true`); deploy the registry HA (3 replicas behind a quorum). Producers do not silently downgrade to raw JSON — fail closed to preserve compatibility guarantees.

---

## Scaling Strategy

| Dimension | 10K events/s | 100K events/s | 1M+ events/s |
|-----------|--------------|---------------|--------------|
| Kafka | 3 brokers, 12 partitions/topic | 6 brokers, 64 partitions | Dedicated clusters per domain, 256+ partitions on hot topics |
| Flink | 4 TMs × 4 slots | 16 TMs, reactive autoscale | 100+ TMs, isolated clusters per criticality tier |
| State | <10 GB/TM, heap viable | RocksDB on NVMe node pool | Tiered: hot RocksDB, warm Redis, cold S3 |
| Checkpoint | 60 s full | 60 s incremental | 30 s incremental |
| DR | Single region | MirrorMaker 2 active-passive | Active-active, geo-partitioned producers |
| Org | 1 DE | 2–3 DE + 1 SRE | Dedicated SRE team, quarterly game days |

**Horizontal** scaling is bounded by partition count — a topic with 64 partitions caps useful Flink source parallelism at 64. Size partitions for the *peak* you expect to scale to; growing them later means topic recreation and a consumer reset. **Vertical** scaling (bigger NVMe, more TM memory) is the lever for large-state operators that can't be parallelized further without reshuffling keys. **Organizationally**, isolate criticality tiers onto separate clusters once a noisy analytics backfill can threaten the fraud SLA — shared clusters are fine until they aren't.

---

## Cost Considerations

Modeled at 100K events/s:

| Cost center | Monthly (est.) | Primary lever |
|-------------|----------------|---------------|
| Confluent Cloud (Kafka) | $8K–$15K | Tiered storage moves cold segments to S3 ($0.023/GB) vs broker EBS ($0.10/GB); right-size partitions |
| Flink compute (EKS) | $12K–$25K | Spot for stateless/non-critical tiers (60–70% off); reactive autoscale off lag |
| Redis (enrichment) | $3K–$6K | Reserved instances; eviction policy; cache only hot keys |
| DynamoDB (operational) | $2K–$5K | On-demand for spiky, provisioned for steady |
| S3 (checkpoints + lake) | $0.5K–$2K | Keep 3 checkpoint generations; expire aggressively |
| OLAP / search | $3K–$8K | ILM tiering of old indices/segments |

The two structural levers unique to streaming: **retention** (every extra day of hot Kafka retention is linear storage cost, so set per-topic retention from replay need, not a flat 7-day default) and **exactly-once overhead** (the 10–15% throughput tax means more compute — reserve transactional sinks for pipelines that actually require them). Tag every job with `pipeline`, `criticality`, `team`, and track `cost_per_million_events` per job to find the outliers.

---

## Operational Considerations

### SLOs

| Metric | SLO | Alert |
|--------|-----|-------|
| Consumer lag (critical) | < 10 s | Warn 30 s, page 5 min |
| End-to-end p99 | < 500 ms (150 ms fraud) | Warn 1 s |
| Checkpoint success | > 99% | Page on 3 consecutive failures |
| DLQ rate | < 0.01% of events | Page on > 100/min |
| Job availability | 99.95% | Page on unplanned restart |

### Runbooks
- **Lag spike** → check TM count and per-partition lag (hot key?) → autoscale → trace upstream volume.
- **Checkpoint timeout** → confirm incremental → check state size → raise timeout → consider TTL cut.
- **DLQ spike** → inspect payload → identify upstream schema/data-quality change → fix source → replay DLQ.
- **Restart loop** → read TM exception → isolate poison pill → ship DLQ-routing fix → skip offset if needed.
- **Upgrade** → `flink savepoint` → deploy `--fromSavepoint` → resume at identical offset+state, zero loss.

For schema-incompatible state migrations, run blue-green: old and new jobs in parallel, drain the old output, cut over once the new job has caught up. End-to-end tracing (OpenTelemetry `trace_id` per event, spans on source/each operator/each sink) is what lets on-call answer "the event is in DynamoDB but not Iceberg" — query Jaeger for the trace and find the operator where the spans stop. See the [observability pattern](../observability/) for the shared tracing backbone.

---

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| <a id="alternative-1-spark-structured-streaming-unified"></a>Spark Structured Streaming | Team is Databricks-native, latency tolerance > 500 ms, < 50K events/s | Micro-batch floor breaches the fraud SLA; large-state checkpoints heavier than Flink incremental |
| Kafka Streams (embedded) | Per-service filter/enrich, no cross-stream joins or global aggregation | State scattered across instances, no global query or central observability |
| Managed (Kinesis Data Analytics / Dataflow) | Small AWS-committed team, modest predictable volume | 2–3× cost premium, Beam learning curve, severe lock-in, no multi-cloud |
| Lambda architecture (batch + speed layer) | Strong correctness needs with a separate authoritative batch recompute | Two codebases and two correctness models to keep in sync; superseded by event-time + late correction |
| Materialize / RisingWave (streaming SQL DB) | Incremental SQL views are the whole workload | Younger ecosystem; less control over state, sinks, and custom operators at our scale |

---

## Interview Discussion Notes

**Framing for a CTO.** I'd open with the decoupling argument, not the technology: the value of the log is that producers and consumers evolve independently and any consumer can replay history without touching the source. Everything else — Flink, watermarks, exactly-once — is in service of making the data on that log *correct and fresh*, and those are the two properties I'd commit to as SLOs.

**Exactly-once, honestly.** I'm precise that "exactly-once" means effectively-once at the sink, achieved by two-phase commit aligned to checkpoints plus idempotent writes — not magic. It costs 10–15% throughput, so I apply it where double-counting is a real business problem (revenue, billing) and accept at-least-once with idempotent sinks elsewhere.

**The correctness story.** Event-time + watermarks + a late side-output is how we get correct windows without a separate batch recompute layer. I contrast this explicitly with Lambda: one codebase, late data handled as incremental correction, results marked `preliminary` → `final`. That usually lands because it removes a whole class of "why don't the batch and streaming numbers match" tickets.

**Where I'd push back on myself.** Flink is real operational weight. If the org is already deep in Databricks and the latency budget is half a second, I'd recommend Spark Structured Streaming and not stand up a second platform — the right answer is the one the team can run at 3am, not the lowest-latency one on paper.

**What I'd measure to know it's working.** Consumer lag, end-to-end p99, checkpoint success rate, and DLQ rate. Those four catch nearly every failure mode in this doc, and they're the dashboard I'd put in front of the CTO.
