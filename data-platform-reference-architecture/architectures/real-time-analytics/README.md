# Real-Time Analytics

> Sub-second OLAP over event streams: Kafka → Flink with event-time watermarking → a columnar real-time store (Pinot/Druid), reconciled against an Iceberg lakehouse for late data and backfills.

This is the pattern you reach for when a dashboard, an alerting rule, or an in-product metric ("trades today", "live conversion funnel", "fraud rate last 5 min") must reflect events that happened **seconds ago** and must stay numerically defensible when those events arrive late or out of order. It is distinct from generic [streaming](../streaming/README.md) (which is about reliable transport and stream processing) and from the [lakehouse](../lakehouse/README.md) pattern (which optimizes for cheap, correct, large-scan analytics). Real-time analytics is the serving problem: ingest a firehose, pre-aggregate it, and answer high-concurrency point/range queries with p99 latency in the tens-to-low-hundreds of milliseconds.

## Problem Statement

A product team ships a "Live Activity" dashboard and an internal fraud console. Both need:

- Metrics that are **never more than a few seconds stale** under steady-state load.
- **Correctness over a 24–48h window** even when mobile clients buffer events offline and replay them hours later.
- **High query concurrency** — hundreds of analysts and embedded widgets hammering the same store, not one BI user running a nightly query.

A warehouse (Snowflake/BigQuery) can answer these queries but micro-batch ingestion and per-query cost make sub-second freshness at high QPS uneconomical. A pure Spark batch lakehouse gives correctness but its freshness floor is the batch cadence — minutes at best. The hard part is not "stream the data"; it is reconciling a **speed layer** that is fast-but-approximate-on-late-data with a **batch/lakehouse layer** that is correct-but-slow, without maintaining two divergent definitions of the same metric.

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Ingest throughput | Sustained event rate into Kafka | 500K–2M events/s peak, 1KB avg |
| End-to-end freshness | Event timestamp → queryable in OLAP store (p99) | < 5 s |
| Query latency | OLAP point/range/groupby (p99) | < 200 ms |
| Query concurrency | Concurrent OLAP queries | 2K+ QPS, 500+ concurrent sessions |
| Late-data window | Out-of-order events still counted | watermark = 1 min; lakehouse correction up to 48 h |
| Correctness | Speed-layer vs batch-layer metric drift after reconciliation | < 0.1% |
| Availability | OLAP serving uptime | 99.95% (≈ 4.4 h/yr) |
| Recovery | Kafka replay + rebuild a segment after corruption (RTO) | < 30 min |
| Cardinality | Distinct dimension combinations per table | 10–100M, with rollup |

## Architecture Diagram

The defining shape is **two write paths into two serving tiers from one ordered log**, plus an explicit reconciliation join. This is a kappa-leaning hybrid: a single semantic definition (the Flink SQL job) emits both to the real-time store and to the lakehouse, and a scheduled job corrects the speed layer using late-arriving truth.

```mermaid
flowchart LR
    subgraph Edge[Producers]
        APP[App / SDK events]
        SVC[Service emit]
        CDC[CDC from OLTP]
    end

    APP -->|async, batched| GW[Ingest gateway / schema validation]
    SVC --> GW
    CDC --> GW
    GW -->|Avro + Schema Registry| K[(Kafka<br/>partitioned by entity_id)]

    subgraph Speed[Speed layer]
        FLINK[Flink SQL<br/>event-time windows<br/>watermark = 1 min<br/>rollup + dedup]
    end

    K -->|exactly-once source| FLINK
    FLINK -->|upsert / realtime segments| PINOT[(Pinot / Druid<br/>realtime + offline tiers<br/>columnar, star-tree index)]
    FLINK -->|append rows| ICE[(Iceberg gold tables<br/>partitioned by event_date)]

    subgraph Batch[Correction layer]
        SPARK[Spark batch<br/>recompute closed windows<br/>incl. late events]
    end

    ICE --> SPARK
    SPARK -->|backfilled offline segments<br/>replace realtime ones| PINOT

    PINOT -->|p99 < 200ms| BROKER[Query broker]
    BROKER --> DASH[Live dashboards]
    BROKER --> ALERT[Streaming alerts / fraud console]
    BROKER --> EMBED[In-product widgets]

    K -.->|DLQ on schema fail| DLQ[(Dead-letter topic)]
```

The arrow that makes this pattern work is `SPARK -->|backfilled offline segments replace realtime ones| PINOT`. Pinot's offline segments overwrite the realtime ones for closed time windows; the realtime tier only ever holds the most recent, still-mutating window. Late events that missed the Flink watermark are picked up by the Spark recompute and land in the offline segment, so a query spanning yesterday reads the corrected number.

## Data Flow

1. **Emit & validate.** Producers send events (with a client-assigned `event_time` and `event_id`) through an ingest gateway that validates against the Confluent Schema Registry (Avro, `BACKWARD` compatibility). Invalid payloads go to a dead-letter topic, not into the stream.
2. **Land in Kafka.** Events are partitioned by `entity_id` (user, account, device) so all events for an entity are ordered on one partition — required for correct per-entity dedup and sessionization. Topic retention is 48 h to match the late-data window and serve as the replay buffer.
3. **Stream-process in Flink.** A Flink SQL job consumes with exactly-once (Kafka source + two-phase-commit sinks), assigns event-time watermarks (`WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE`), deduplicates on `event_id`, and computes tumbling/hopping window aggregates. State lives in RocksDB with checkpoints to S3 every 30 s.
4. **Dual-write.** The same job upserts rollup rows into the Pinot realtime tier and appends the underlying enriched events to Iceberg gold tables. One job, one metric definition — no second codebase to drift.
5. **Serve hot queries.** Pinot's broker fans out to realtime + offline segments, merges, and returns. Star-tree indexes pre-materialize common group-bys so a `SELECT count(*) ... GROUP BY country` over a billion rows is a star-tree lookup, not a scan.
6. **Correct in batch.** Every 30–60 min a Spark job recomputes **closed** windows from Iceberg (which now contains late events that arrived after the Flink watermark fired), writes Pinot **offline segments**, and pushes them. Pinot replaces the corresponding realtime segments. The speed layer's approximation is overwritten by ground truth on a lag of < 1 h.
7. **Alert & embed.** Alerting rules and in-product widgets query the broker directly; because the offline tier is authoritative for older windows, alert backtests and live evaluation use the same numbers.

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Ingest gateway | Schema validation, DLQ routing, auth, rate limiting | Platform | Kafka REST / custom gateway, Schema Registry |
| Kafka | Ordered, replayable log; the single source of truth for events | Platform | Apache Kafka / MSK, 48 h retention, `min.insync.replicas=2` |
| Flink SQL job | Event-time windowing, dedup, watermarking, dual-write | Domain (on platform runtime) | Flink 1.18, RocksDB state, S3 checkpoints |
| Pinot / Druid | Sub-second columnar OLAP serving with realtime + offline tiers | Platform | Apache Pinot, star-tree index, upsert tables |
| Iceberg gold | Correct, replayable store of enriched events for recompute & ad-hoc | Domain | Iceberg on S3, partitioned by `event_date` |
| Spark correction job | Recompute closed windows, build & push offline segments | Platform | Spark 3.5, Iceberg reader, Pinot segment writer |
| Query broker | Scatter-gather across tiers, result merge | Platform | Pinot broker |

## Technology Choices

**Apache Pinot** for the serving store. It was built at LinkedIn for exactly this — user-facing analytics at high QPS with the realtime/offline tier split that makes lambda-style correction native rather than bolted on. Star-tree indexes turn high-cardinality group-bys into pre-aggregated lookups.

**Apache Flink** over Spark Structured Streaming for the speed layer. Flink's event-time watermarking and true record-at-a-time processing give a sub-second freshness floor; Spark micro-batch adds a trigger-interval tax. Flink's two-phase-commit sinks give exactly-once into both Kafka-adjacent sinks and external systems.

**Iceberg** as the correction/backfill layer (not Delta or Hudi here) for snapshot isolation and cheap partition-level rewrites when reprocessing a day. See the [lakehouse](../lakehouse/README.md) doc for the table-format comparison.

**Rejected:**

| Option | Why rejected |
|--------|-------------|
| Warehouse-only (Snowflake/BigQuery) | Per-query cost and micro-batch ingest can't hit 2K QPS at < 200 ms / < 5 s freshness economically |
| ClickHouse | Excellent single-node scan speed, but realtime ingest + late-data correction + tiered segment swap is more manual than Pinot's native model |
| Pure lambda (separate batch + speed codebases) | Two metric definitions drift; we keep one Flink definition and reconcile via segment replacement |
| Elasticsearch for metrics | Great for logs/search, but aggregation cost at high cardinality and rollup story are weaker than a purpose-built OLAP store |

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Hybrid speed + correction layer | Sub-second freshness *and* eventual correctness from one definition | Two-tier mental model; offline-segment push must be operationally reliable |
| Partition Kafka by `entity_id` | Correct per-entity dedup/sessionization | Hot entities create partition skew; needs a salting fallback |
| Star-tree pre-aggregation | Fixed-latency group-bys regardless of scan size | Index storage cost; must predeclare dimension splits — new ad-hoc dims are slow |
| Watermark = 1 min | Bounds Flink state size; emits results fast | Events later than 1 min are wrong in the speed layer until batch correction lands |
| 48 h Kafka retention | Replay window covers most operational incidents | Storage cost; doesn't cover multi-day outages (lakehouse is the deeper backstop) |
| Upsert tables in Pinot | Latest-value semantics for mutable entities | Upsert metadata is heap-resident — caps practical primary-key cardinality per server |

## Failure Modes

| Failure | Detection signal | Mitigation |
|---------|-----------------|------------|
| Flink checkpoint failures / state too large | `lastCheckpointDuration` climbing, checkpoint timeouts in Flink UI | Increase parallelism, tune RocksDB block cache, shorten window or watermark; alert on checkpoint age > 2× interval |
| Watermark stall (one idle partition holds back event time) | `currentWatermark` flat while data flows; downstream windows never fire | `withIdleness(Duration.ofSeconds(30))` on the watermark strategy; alert on watermark lag |
| Kafka partition skew (hot `entity_id`) | One consumer lag spiking while others are flat | Salt the key (`entity_id#bucket`) for the offending tenant; re-aggregate the salt downstream |
| Pinot realtime consumption lag | `llc.segment` consuming lag metric rising; freshness SLO breach | Add realtime servers / increase partition→server mapping; check Flink upsert backpressure |
| Offline segment push fails — speed layer never corrected | Drift between Pinot offline tier and a daily Iceberg recompute > 0.1% | Recon job that compares Pinot vs Iceberg per window and pages; idempotent re-push of the segment |
| Schema-incompatible producer | Spike on DLQ topic, Schema Registry rejects | DLQ is non-blocking; quarantine, fix producer, replay DLQ through gateway |
| Duplicate events on Kafka redelivery | Counts inflated vs source-of-truth | Flink dedup on `event_id` within window; Iceberg recompute is the authority |

## Scaling Strategy

**Horizontal.** Kafka partitions set the ceiling on Flink parallelism — provision partitions for peak (rule of thumb: target < 70% of a partition's throughput at peak). Pinot scales by adding servers and increasing the partition-to-server replica group count; realtime and offline servers scale independently so query load and ingest load don't contend.

**Vertical / layout.** The biggest serving wins are layout, not bigger boxes: pick star-tree split dimensions from the actual top group-by columns, set segment size to ~100–500 MB (too small = broker fan-out overhead, too large = poor pruning), and choose sorted columns to get range-pruning for free. On the Flink side, RocksDB block cache and managed memory fraction are the knobs before adding TaskManagers.

**Organizational.** Domains own their Flink SQL definition and Iceberg gold schema; the platform owns Kafka, the Pinot cluster, the segment-push machinery, and the recon SLO. New metrics are a Flink SQL PR plus a Pinot table config — not a new pipeline.

## Cost Considerations

- **Pinot serving is the dominant line item** — it's memory- and SSD-heavy because hot segments are mostly RAM-resident. Lever: aggressive **rollup** at ingest (don't store raw events in Pinot; store pre-aggregated rows) and tier old offline segments to slower/cheaper storage with a retention that matches actual query patterns (most live dashboards never look past 7–30 days).
- **Star-tree indexes trade storage for latency** — only build them for dimension sets that real queries use; an unused star-tree is pure cost.
- **Flink state** in RocksDB checkpoints to S3 — keep the watermark tight so window state doesn't balloon; S3 PUT volume from frequent checkpoints is a real (small) line.
- **Kafka** — 48 h retention at 2M msg/s is significant; compress with `zstd` and right-size retention to the replay window you actually exercise.
- **Egress** — co-locate Pinot, Flink, and Kafka in one region/AZ-aware setup; cross-AZ replication traffic on Kafka is a frequent surprise.

## Operational Considerations

- **SLOs:** freshness p99 < 5 s, query p99 < 200 ms, recon drift < 0.1%, serving availability 99.95%. Each has a dashboard panel and a paging rule on sustained breach (not single spikes).
- **Runbooks:**
  - *Replay:* reset the Flink consumer group to a Kafka offset/timestamp, let it rebuild Pinot realtime segments; offline tier is untouched.
  - *Segment rebuild:* re-run the Spark correction job for the affected `event_date` partition from Iceberg, push offline segments, verify recon.
  - *Watermark stall:* check per-partition `currentWatermark`, apply idleness, restart job from latest checkpoint (not from scratch).
- **On-call** owns three dashboards: Kafka consumer lag, Flink checkpoint/watermark health, Pinot ingestion lag + query latency. Most pages are lag-driven and resolve by scaling the lagging tier.
- **Schema changes** go through registry compatibility checks in CI; a `BACKWARD`-incompatible change is a blocked PR, not a 3 a.m. page.
- **Recon is a first-class job**, not a quarterly audit — it runs every cycle and is the early-warning for the silent "offline push failed" failure mode.

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| Warehouse + materialized views / streaming inserts | Freshness needs are minutes, concurrency is modest, team already lives in SQL | Can't sustain 2K QPS at < 200 ms; ingest cost scales badly |
| Druid instead of Pinot | Heavier ad-hoc slice-and-dice, existing Druid ops expertise | Pinot's upsert + star-tree + tiered model fits user-facing metrics better here |
| Pure kappa (no batch correction) | Late data is genuinely negligible (server-side events only) | Mobile/offline replay makes late data real; without correction the numbers are wrong |
| Materialize / RisingWave (streaming SQL DB) | Smaller scale, want SQL-native incremental views without a separate OLAP store | Maturity and high-QPS serving story at our scale; revisit as they harden |
| Classic lambda with two codebases | Legacy migration where rewriting the batch path is risky | Maintains two metric definitions that inevitably diverge |

## Interview Discussion Notes

- **Frame it as a serving problem, not a streaming problem.** A CTO has heard "we use Kafka and Flink" a hundred times. The interesting decision is the **realtime/offline tier split and the reconciliation contract** — how the system stays fast *and* eventually correct from a single metric definition.
- **Be specific about late data.** "We watermark at 1 minute, the speed layer is approximate beyond that, and a sub-hour Spark recompute from Iceberg overwrites the offline segments with ground truth." That sentence demonstrates you've actually run this, not just drawn it.
- **Name the SLO and the cost lever in the same breath:** freshness p99 < 5 s and query p99 < 200 ms, achieved by rollup-at-ingest and star-tree indexes — which are also the main cost control. Senior signal is connecting the SLO to the bill.
- **Have one war story ready:** the silent failure is the offline segment push breaking while the realtime tier keeps serving — dashboards look fine, but yesterday's corrected numbers never land. The fix is treating recon as a paging SLO, not a report.
- **Know when *not* to build this.** If freshness can be minutes and concurrency is low, a warehouse with streaming inserts is cheaper and simpler. This pattern earns its complexity only at high QPS with hard freshness.
