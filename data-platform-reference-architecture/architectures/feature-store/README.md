# Feature Store

> A dual-store system that guarantees a feature computed for training is byte-identical to the one served at inference, with a single registry as the source of truth for definitions, freshness, and lineage.

## Problem Statement

The failure that motivates a feature store is training-serving skew. A fraud model trained on `txn_count_7d` computed in a Spark batch job scores beautifully offline, then degrades in production because the online service recomputes `txn_count_7d` from a slightly different SQL expression, a different time-window convention (rolling vs. calendar), or stale data. By the time AUC drops in production monitoring, weeks of decisions have already been made on bad scores.

The second failure is duplication. Without a registry, every team reinvents `user_avg_session_length` with subtly different logic. There is no discovery, no reuse, no lineage from a model back to the exact transformation and source table that produced a value. A point-in-time correctness bug — joining a label from `2024-03-01` against a feature aggregated through `2024-03-05` — leaks future information into training and inflates offline metrics that collapse on deployment.

A feature store solves three things concretely:

1. **One definition, two materializations.** A feature is authored once. The same logic materializes to an offline store (lakehouse, for training and backfill) and an online store (low-latency KV, for serving).
2. **Point-in-time correctness.** Training datasets are built with an as-of join so each label row only sees feature values that existed at or before the label timestamp.
3. **A registry as contract.** Entities, feature definitions, freshness SLAs, owners, and lineage live in one catalog that both pipelines and serving read from.

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Online read latency | p99 single-entity lookup (50–200 features) | < 10 ms p99, < 4 ms p50 |
| Online read throughput | Peak serving QPS (fraud + ranking) | 80K QPS sustained, 150K burst |
| Feature freshness | Streaming features (e.g. `txn_count_5m`) | < 30 s event-to-online |
| Feature freshness | Batch features (e.g. `txn_count_90d`) | materialized by 06:00 UTC daily |
| Offline scale | Historical feature rows for training/backfill | 50–200 TB Iceberg, 5+ years retention |
| Point-in-time correctness | As-of join skew tolerance | 0 future leakage; correctness is non-negotiable |
| Training-serving parity | Offline vs. online value mismatch rate | < 0.01% rows, alerted at 0.1% |
| Registry availability | Definition/metadata reads | 99.95% |
| Online store availability | Serving path | 99.99% (it sits in the request path of revenue models) |
| Backfill | Recompute a feature over 1 year of history | < 6 h for a typical aggregation |

## Architecture Diagram

```mermaid
flowchart TB
    subgraph sources[Sources]
        OLTP[(Operational DBs)]
        EVT[Event Streams]
    end

    subgraph registry[Feature Registry + Definitions]
        DEF["Feature & Entity Defs<br/>(Python/SQL, versioned)"]
        CAT["Registry Catalog<br/>(owners, freshness SLA, lineage)"]
    end

    subgraph compute[Materialization Engines]
        STR["Streaming<br/>Spark Structured Streaming / Flink"]
        BAT["Batch<br/>Spark on Iceberg"]
    end

    subgraph offline[Offline Store - Lakehouse]
        ICE["Iceberg feature tables<br/>(event_ts, entity, value)"]
    end

    subgraph online[Online Store - low-latency KV]
        KV["Redis / DynamoDB<br/>(entity_key to feature vector)"]
    end

    subgraph consume[Consumers]
        TRAIN["Training pipeline<br/>get_historical_features() as-of join"]
        SERVE["Model serving<br/>get_online_features()"]
    end

    DEF --> CAT
    CAT -.governs.-> STR
    CAT -.governs.-> BAT
    OLTP --> BAT
    OLTP --> STR
    EVT --> STR
    BAT --> ICE
    STR --> ICE
    STR --> KV
    ICE -- "materialize / scheduled push" --> KV
    ICE --> TRAIN
    KV --> SERVE
    CAT -.read by.-> TRAIN
    CAT -.read by.-> SERVE
    TRAIN -. logged scores .-> ICE
    SERVE -. served-feature log .-> ICE
```

The non-negotiable property in this diagram: **`STR` and `BAT` consume the same feature definition from the registry**, and both the offline and online stores derive from that single definition. The dashed "served-feature log" edge is what lets you detect skew — you log what was actually served and reconcile it against what the offline store says should have been served.

## Data Flow

### Offline / training path

1. An engineer authors a feature view in code: entity (`user_id`), source (`txn_events`), transformation (`COUNT(*) OVER 90d`), and a freshness SLA. It is registered, versioned, and assigned an owner in the registry.
2. A scheduled Spark job reads the source from Iceberg, applies the transformation, and writes rows `(user_id, event_ts, txn_count_90d)` into the offline Iceberg feature table partitioned by date. Writes use `MERGE INTO` so re-runs are idempotent.
3. A training job calls `get_historical_features(entity_df, features)`. `entity_df` carries `(user_id, label_ts)`. The engine performs an **as-of join**: for each label row it selects the latest feature value where `feature.event_ts <= label_ts`. This is the point-in-time join and it is the entire reason offline metrics match production.
4. The resulting training set is handed to the [ML platform](../ml-platform/README.md) for model fitting. The feature view versions used are recorded with the model artifact.

### Online / serving path

5. Streaming features are computed continuously: Spark Structured Streaming / Flink reads the event stream, maintains windowed state (e.g. `txn_count_5m`), and writes the current value directly to the online KV store keyed by `user_id`.
6. Batch features are pushed to the online store after each materialization — either by the batch job itself or a separate "materialize to online" step that reads the latest offline partition and bulk-writes to Redis/DynamoDB.
7. At inference, the serving service calls `get_online_features(user_id, feature_list)`. This is a single multi-get against the KV store returning the full feature vector in one round trip. No SQL, no aggregation — values are precomputed.
8. The served feature vector is logged back to a `served_features` Iceberg table. A daily reconciliation job recomputes the same features from the offline store as-of the serve timestamp and compares — this is the skew detector.

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Feature registry | Source of truth for definitions, entities, versions, freshness SLA, lineage | Platform | Feast registry / Tecton / custom catalog on Postgres + Git |
| Streaming materialization | Compute fresh features from event streams, write to online + offline | Platform + domain | Spark Structured Streaming, Flink |
| Batch materialization | Compute large-window aggregations on history, write offline + push online | Domain | Spark 3.5 on Iceberg, Airflow-scheduled |
| Offline store | Versioned, time-travel feature history for training and backfill | Platform | Apache Iceberg on S3, Glue/Nessie catalog |
| Online store | Low-latency serving of current feature vectors | Platform | Redis (in-memory) or DynamoDB (managed, autoscaling) |
| As-of join engine | Point-in-time correct training set assembly | Platform (lib) | Spark range join / Feast `get_historical_features` |
| Skew reconciliation | Detect offline/online drift from served logs | Platform | Scheduled Spark job + alerting |
| Serving SDK | `get_online_features` client used inside model services | Platform | Thin client over KV + registry |

## Technology Choices

**Offline store: Apache Iceberg on S3.** Snapshot isolation and time travel give reproducible training sets — you can pin a feature table to a snapshot ID and rebuild a dataset exactly. Hidden partitioning and `MERGE INTO` make idempotent backfills clean. Hive tables were rejected: no atomic commits, no time travel, painful schema evolution. Delta was a close call; we standardized on Iceberg for catalog-engine independence (Spark, Trino, Flink all read it) consistent with the [lakehouse pattern](../lakehouse/README.md).

**Online store: Redis for sub-10ms tiers, DynamoDB for large/managed tiers.** Redis gives p99 < 2 ms for the hottest fraud features but you own memory sizing and failover. DynamoDB gives single-digit-ms p99 with autoscaling and zero ops, at higher per-request cost. We run both: Redis for the latency-critical request-path models, DynamoDB for the long tail of feature groups where 8–10 ms is fine. Cassandra was rejected — operationally heavier than DynamoDB with no latency win for this access pattern (point lookups by key).

**Streaming engine: Spark Structured Streaming, with Flink for the tightest-latency views.** Structured Streaming reuses the same DataFrame transformation code as batch, which keeps the offline/online definition genuinely shared. Where we need sub-second windowed state with event-time watermarks beyond what micro-batch gives, we use Flink — see the [streaming pattern](../streaming/README.md) for the watermarking and state design.

**Registry: Feast as the framework, backed by a Postgres registry and Git-versioned definitions.** Feature definitions live in code, reviewed in PRs, with the registry as the materialized index. Tecton was evaluated and is excellent but is a managed dependency and cost center; for a platform team that already runs Spark/Iceberg/Kafka, Feast plus our own materialization gives more control. A pure home-grown registry was rejected — the registry/SDK/as-of-join surface is large and not where we want to spend differentiated engineering.

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Dual offline + online store | Correct training history AND fast serving from one definition | Two materializations to keep in sync; skew is now a thing you must actively monitor |
| Push-based online materialization | Low serving latency, no compute at read | Online value is as fresh as the last push; cold features need a fallback path |
| As-of join for training sets | Eliminates future-label leakage | Range joins are expensive; large `entity_df` over wide windows can be a heavy shuffle |
| Redis for hot tier | p99 < 2 ms | Memory cost, eviction risk, manual failover/replication design |
| Feast over Tecton | Control, no per-feature licensing | You own materialization scheduling, monitoring, and the online sync job |
| Streaming + batch for the same feature family | Fresh short windows + cheap long windows | Two code paths can diverge; lambda-style reconciliation overhead |

## Failure Modes

| Failure | Detection signal | Mitigation |
|---------|-----------------|------------|
| Training-serving skew (online value != offline as-of value) | Reconciliation job mismatch rate > 0.1%; production AUC drop with stable offline AUC | Single shared definition; fail materialization on schema/logic drift; block deploys on skew alert |
| Future leakage in training set | Offline AUC suspiciously high vs. backtest; mismatch between offline and live performance | Enforce as-of join in the SDK — never let teams hand-roll the feature join; add a leakage test that shifts label_ts and expects degradation |
| Online store staleness | `feature_event_ts` lag metric exceeds freshness SLA; serving reads old values | Per-feature freshness SLA in registry; alert on materialization lag; serve `null` + default rather than a stale value past TTL |
| Hot-key skew in streaming state | Flink/Spark task with `txn_count_5m` for a viral entity backs up; checkpoint duration spikes | Key salting for hot entities; bounded state TTL; separate stream for known hot partitions |
| Online store overload at peak | Redis `instantaneous_ops_per_sec` saturating, p99 latency climbing past 10 ms | Read replicas, client-side feature-vector caching, request hedging; pre-warm before known traffic spikes |
| Backfill clobbers fresh streaming values | Streaming `txn_count_5m` overwritten by a stale batch backfill push | Namespace online keys by materialization source; never let batch push streaming-owned features; use write timestamps with last-writer-wins guards |
| Registry/definition drift | A model serves a feature version the offline store no longer materializes | Pin feature view versions to model artifacts; registry rejects deleting a version still referenced by a deployed model |

## Scaling Strategy

**Online store (horizontal).** Redis Cluster shards the keyspace by `entity_key`; add shards and read replicas to grow QPS. DynamoDB scales by on-demand or provisioned capacity with autoscaling — watch for hot-partition throttling on skewed entity distributions and add a write-sharding suffix if needed.

**Materialization (horizontal).** Batch jobs scale with Spark executors; the cost knob is shuffle size on the as-of join. Tune with:

```properties
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.adaptive.skewJoin.enabled=true
spark.sql.shuffle.partitions=2000        # raised for wide-window aggregations
```

Streaming jobs scale by Kafka partition count and parallelism; keep windowed state bounded with TTL so checkpoints stay small.

**Offline store (file layout).** Compact Iceberg feature tables to 128–256 MB files; sort by `(entity_id, event_ts)` so as-of range joins prune aggressively. Expire snapshots on a retention window — feature tables accumulate snapshots fast under frequent `MERGE INTO`.

**Organizational.** Domains own feature definitions and their materialization SLAs; the platform owns the registry, the online store, the as-of-join library, and the skew detector. A feature is not "done" until it has an owner, a freshness SLA, and reconciliation enabled — that gate is enforced in the registry, not in a wiki.

## Cost Considerations

- **Online store memory is the dominant cost.** A feature vector of 200 floats per entity over 100M entities is roughly 80 GB before overhead — Redis charges for that 24/7. Lever: TTL inactive entities, store only request-path features online, keep the long tail offline-only.
- **As-of join compute** is the batch cost driver. Lever: pre-sort and partition feature tables; restrict `entity_df` to the actual label set rather than a full cross join; cache reusable feature panels.
- **Streaming state and checkpointing** to S3 incurs steady I/O. Lever: bound state with watermarks and TTL; avoid unbounded `groupBy` on high-cardinality keys.
- **Small-file tax** on frequent `MERGE INTO` writes inflates S3 request counts and slows reads. Lever: scheduled compaction; batch micro-writes.
- **Double materialization** means you pay to compute most features twice (offline + online). Lever: derive the online push from the offline output rather than recomputing, where freshness SLA allows.

## Operational Considerations

**SLOs.** Online read p99 < 10 ms; streaming freshness < 30 s; batch materialization complete by 06:00 UTC; skew mismatch < 0.1%. These page; everything else is a ticket.

**Runbooks.**
- *Skew alert fired:* diff the served-feature log against the offline as-of recompute for the offending feature, identify whether streaming or batch drifted, freeze deploys of models depending on that feature, fix the materialization, backfill the online store.
- *Online store latency breach:* check shard CPU and `ops/sec`, add replicas, enable client-side caching, shed non-critical feature reads via the registry's criticality flag.
- *Materialization missed SLA:* check Spark job, upstream source freshness, and Kafka lag; if the offline store is current but online is stale, run the targeted online push rather than a full recompute.
- *Backfill request:* pin the source Iceberg snapshot, run the recompute into a staging table, validate as-of correctness on a sample, then `MERGE INTO` the feature table.

**On-call** owns the online store and materialization schedules. Skew and freshness dashboards are the first screens checked each shift. Quarterly, audit the registry for orphaned features (no owner, no consuming model) and retire them.

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| No store — compute features in the model service | Tiny model count, simple features, one team | Guarantees training-serving skew; no reuse, no lineage; recompute cost in the request path |
| Online-only (no offline store) | Pure real-time models, no batch training | No reproducible training history; no backfill; no point-in-time correctness |
| Offline-only (lakehouse features, no online store) | Batch scoring only, no sub-second serving | Cannot meet < 10 ms serving SLA; useless for request-path models |
| Managed (Tecton / SageMaker / Vertex Feature Store) | Small platform team, want it turnkey, budget for it | Per-feature/managed cost; less control over materialization and store internals; lock-in |
| Single-table "wide feature table" in the warehouse | Analytics-style features, no real-time | Warehouse point lookups are tens of ms+; no streaming freshness; not a serving store |

## Interview Discussion Notes

When I present this to a CTO, I lead with the one number that matters: **training-serving skew, measured as offline-vs-online mismatch rate**, and how the architecture drives it toward zero. Everything else — the dual store, the registry, the as-of join — is in service of that guarantee plus the serving latency SLA.

The point-in-time join is where I show depth. Most candidates describe "an online and an offline store"; the senior signal is explaining *why the offline join must be as-of* and what bug you get without it (future leakage, inflated offline AUC that collapses in prod). I tie it to a concrete failure I'd own: a model that looked great offline and underperformed live because the feature join saw post-label data.

I'm explicit about the boundary with the [ML platform](../ml-platform/README.md): the feature store owns features, not models or training orchestration. And I'm explicit about cost honesty — the online store memory bill and double materialization are real, and the answer is disciplined tiering (only request-path features go online), not pretending it's free. The close is organizational: a feature isn't shipped until it has an owner, a freshness SLA, and skew reconciliation turned on, and that gate lives in the registry where it's enforced — not in documentation where it's ignored.
