# ML Platform

> A lakehouse-backed feature and model serving platform: one feature definition, computed once, served identically to training (offline) and inference (online), with lineage from raw event back to the prediction that used it.

## Problem Statement

The recurring failure in production ML is not model quality — it's the gap between how a feature is computed during training and how it's computed at serving time. A data scientist writes a 30-day rolling spend aggregate in a notebook over a Spark DataFrame. Six weeks later the same logic gets reimplemented in a low-latency Java service reading from DynamoDB, and the two diverge by a few percent because the batch job uses `event_time` and the online path uses `processing_time`. The model's AUC in offline eval is 0.87; online it behaves like 0.79. Nobody can explain why until someone diffs the feature vectors by hand.

This platform solves three concrete problems:

1. **Training/serving skew.** A feature is defined once (a transformation + an entity key + a timestamp column) and materialized to both an offline store (Iceberg on S3) and an online store (Redis/DynamoDB) from the *same* definition.
2. **Point-in-time correctness.** Training sets must be assembled with no label leakage — for a label observed at `T`, every feature value must be as-of `T`, never a value written after `T`. This requires as-of joins, not naive joins on entity key.
3. **Promotion governance.** A model that touches PII features or drives a credit/fraud decision cannot reach production without lineage (which features, which versions, which training data snapshot), a registered model artifact, and a reproducible training run.

Scope: feature engineering, the feature store (online + offline), the model registry, and the serving path. Model *architecture search* and *labeling infrastructure* are out of scope — they consume this platform but aren't built by it.

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Online feature latency | p99 for a single-entity multi-feature lookup (≤200 features) | < 10 ms server-side, < 25 ms incl. network |
| Online throughput | Peak feature-vector reads at decision time | 50K QPS sustained, 120K QPS burst |
| Feature freshness (streaming) | Event → readable in online store | p95 < 30 s |
| Feature freshness (batch) | Daily aggregates landed in offline + online store | by 06:00 local, SLA-backed |
| Offline store scale | Historical feature values for backfill/training | ~3 PB Iceberg, 2-year retention |
| Point-in-time correctness | Training-set assembly with zero future leakage | enforced by as-of join, validated in CI |
| Online/offline consistency | Drift between the two stores for the same feature/entity/timestamp | < 0.1% mismatched rows, monitored daily |
| Model promotion | Experiment → staging → prod | gated by lineage + eval thresholds + approval |
| Reproducibility | Re-run a 90-day-old training job to the same metrics | feature + data + code snapshot pinned |
| Availability (serving) | Online feature retrieval | 99.95%, multi-AZ |

## Architecture Diagram

```mermaid
flowchart LR
    subgraph SRC[Raw signals]
        EV[Clickstream / app events\nKafka]
        TX[Transactional CDC\nDebezium]
        BATCH[Daily snapshots\nS3 / warehouse]
    end

    subgraph DEF[Feature definitions - declarative]
        REG[(Feature Registry\nname, entity, dtype,\nTTL, owner, PII tag)]
    end

    subgraph COMPUTE[Feature computation - shared logic]
        STREAM[Spark Structured Streaming\nwatermarked windows]
        BATCHJOB[Spark batch\nrolling aggregates]
    end

    subgraph STORE[Dual materialization]
        OFF[(Offline store\nIceberg on S3\nfull history, partitioned by\nentity + event_date)]
        ON[(Online store\nDynamoDB / Redis\nlatest value per entity, TTL)]
    end

    subgraph TRAIN[Training]
        PIT[Point-in-time join\nas-of label timestamp]
        TRJOB[Training job\nSpark + framework]
        MR[(Model Registry\nMLflow\nartifact + signature + lineage)]
    end

    subgraph SERVE[Inference]
        FS[Feature server\ngRPC, batched gets]
        MODEL[Model server\nKServe / SageMaker]
        APP[Application\nfraud / reco / risk decision]
    end

    EV --> STREAM
    TX --> STREAM
    BATCH --> BATCHJOB
    REG -. governs .-> STREAM
    REG -. governs .-> BATCHJOB
    STREAM --> ON
    STREAM --> OFF
    BATCHJOB --> OFF
    BATCHJOB --> ON
    OFF --> PIT
    PIT --> TRJOB
    TRJOB --> MR
    MR --> MODEL
    ON --> FS
    FS --> MODEL
    APP --> MODEL
    MODEL --> APP
    MODEL -. logs features+pred .-> OFF
```

The non-negotiable property in this diagram: `STREAM` and `BATCHJOB` write to **both** `OFF` and `ON` from one definition in `REG`. Training reads `OFF` through a point-in-time join; serving reads `ON` directly. The dashed line from `MODEL` back to `OFF` is feature/prediction logging — it closes the loop for drift detection and is what makes "why did the model output 0.9 here" answerable months later.

## Data Flow

1. **Define.** An engineer registers a feature in the registry: `entity=user_id`, `name=spend_30d`, `dtype=float`, `source=transactions_kafka`, `ttl=2d`, `pii=false`, `owner=risk-team`. The registry is the contract; no feature reaches a store without a registered definition.
2. **Compute (streaming).** Spark Structured Streaming consumes the Kafka/Debezium topics, applies a watermarked window (`withWatermark("event_time", "10 minutes")`), and computes incremental aggregates. The window logic lives in a shared library so the batch path uses the identical function.
3. **Compute (batch).** A nightly Spark job recomputes long-horizon aggregates (90d, 365d) from the offline history — windows that are too expensive to maintain incrementally — and corrects any streaming approximation. This is a deliberate Lambda-style reconciliation: batch is the source of truth, streaming provides freshness.
4. **Materialize offline.** Both paths `MERGE INTO` Iceberg tables partitioned by `(entity_type, event_date)`. Every row carries `event_timestamp` and `created_timestamp` — the first for as-of correctness, the second for debugging late arrivals.
5. **Materialize online.** The latest value per entity is upserted to DynamoDB/Redis keyed by `entity_id#feature_view`, with a TTL matching the registered freshness so stale features expire rather than silently serving old data.
6. **Assemble training set.** Given a labels DataFrame (`entity_id`, `label`, `label_timestamp`), a point-in-time join pulls each feature's value as of `label_timestamp` from the offline store. This is the leakage firewall.
7. **Train + register.** The training job logs metrics, the model artifact, the input feature list with versions, and the offline-store snapshot ID to MLflow. The run is reproducible because every input is pinned.
8. **Promote.** Promotion to `staging` then `production` is gated: eval metrics above threshold, no unregistered or deprecated features, PII features carry an approved purpose, and a human approves prod.
9. **Serve.** At decision time the feature server does a single batched get for the entity's full vector from the online store (sub-10ms), the model server scores, the application acts.
10. **Log + monitor.** The served feature vector and the prediction are logged back to the offline store. A daily job compares online-vs-offline values for the same entity/timestamp and computes feature drift (PSI) against the training distribution.

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Feature registry | Source of truth for feature definitions, schemas, TTLs, PII tags, ownership | Platform | Feast registry / custom on Postgres |
| Streaming compute | Low-latency incremental feature materialization with watermarking | Platform (engine), Domain (logic) | Spark Structured Streaming, Kafka, Debezium |
| Batch compute | Long-horizon aggregates, backfills, streaming reconciliation | Domain teams | Spark on EMR/Databricks, Airflow |
| Offline store | Full feature history; backing for training + point-in-time joins | Platform | Apache Iceberg on S3, partitioned + sorted |
| Online store | Latest feature value per entity for sub-10ms serving | Platform | DynamoDB (scale) or Redis (latency) |
| Point-in-time join | Leakage-free training-set assembly | Platform (library), Domain (usage) | Spark as-of join on event_timestamp |
| Model registry | Versioned artifacts, signatures, lineage, stage transitions | Platform | MLflow Model Registry |
| Feature server | Batched online retrieval at inference | Platform | Feast feature server (gRPC) |
| Model server | Hosts the scoring endpoint, autoscaling | Platform | KServe or SageMaker endpoints |
| Monitoring | Online/offline consistency, freshness, drift (PSI), serving latency | Platform | Custom Spark jobs + Prometheus/Grafana |

## Technology Choices

**Offline store: Apache Iceberg on S3.** Chosen for hidden partitioning, `MERGE INTO` for upserts/late-data correction, time travel (training reproducibility against a snapshot ID), and engine neutrality — the same tables back Spark training jobs and ad-hoc Trino analysis. This mirrors the choices in the sibling [lakehouse](../lakehouse/README.md) pattern. *Rejected:* Delta Lake — equally capable, but Iceberg's snapshot model and broader engine support fit a multi-team ML org better; raw Parquet directories — no atomic upsert, no time travel, brutal small-file problem under streaming writes.

**Online store: DynamoDB for scale, Redis for the lowest-latency tier.** DynamoDB gives predictable single-digit-ms gets at 50K+ QPS with no capacity planning headaches (on-demand) and a native TTL. Latency-critical paths (sub-5ms, e.g. ad bidding) use Redis with a replica per AZ. *Rejected:* serving features directly from Iceberg/Trino — query latency is 100ms–seconds, two to three orders of magnitude over budget; Cassandra — operationally heavier than DynamoDB for the same access pattern.

**Compute: Spark for both batch and streaming.** One engine, one feature-logic library shared across paths — this is the single biggest lever against training/serving skew. Structured Streaming's watermarking and stateful aggregations cover the freshness requirement. *Rejected:* Flink for streaming — lower latency and better state management, but running Flink *and* Spark means maintaining two implementations of every feature, reintroducing the skew this platform exists to kill. The skew risk outweighs Flink's latency edge for feature aggregates measured in seconds, not milliseconds.

**Feature store framework: Feast.** Provides the registry, the dual-store abstraction, point-in-time joins, and a feature server out of the box. *Rejected:* fully custom — 12+ months of platform work to reach parity; vendor feature stores (Tecton, SageMaker Feature Store) — strong, but Feast keeps the offline store as plain Iceberg we already own and avoids lock-in on the most expensive data tier.

**Model registry: MLflow.** De-facto standard for run tracking, artifact storage, model signatures, and stage transitions, with a clean API for gating promotion in CI. *Rejected:* W&B — excellent for experiment tracking but heavier than needed for the registry/promotion role here.

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Dual store (offline Iceberg + online KV) | Correct training history *and* fast serving | Two systems to keep consistent; consistency must be actively monitored, not assumed |
| Lambda-style batch + streaming reconciliation | Freshness from streaming, correctness from batch | Two code paths; bugs hide in the seam between approximate and exact |
| One engine (Spark) for both paths | Shared feature logic eliminates a major skew source | Streaming latency floor (~seconds) higher than Flink; not viable for true sub-second feature computation |
| Point-in-time joins for training sets | Eliminates label leakage structurally | As-of joins are expensive at PB scale; needs partition pruning + sort order to be tractable |
| Feature TTL in online store | Stale features expire instead of silently serving | A missed materialization run surfaces as *missing* features (loud) rather than *stale* (silent) — by design, but requires fallback handling |
| Promotion gates in CI | No ungoverned model reaches prod | Adds friction; teams will try to route around it unless the platform path is genuinely faster than ad-hoc |

## Failure Modes

| Failure | Detection signal | Mitigation |
|---------|-----------------|------------|
| Online/offline skew (same feature diverges between stores) | Daily consistency job reports mismatch rate > 0.1% | Both writes derive from one definition; on breach, replay the batch path to overwrite online from the canonical offline value |
| Label leakage in a training set | Offline AUC suspiciously high; CI as-of-join assertion fails | Mandatory point-in-time join; CI test asserts no feature `event_timestamp > label_timestamp` |
| Streaming consumer lag | Kafka consumer-group lag rising, online freshness p95 > 30s | Autoscale streaming executors; alert at lag > 1M messages; online TTL ensures stale values expire rather than mislead |
| Online store hot partition | DynamoDB throttling on a few celebrity entity keys; serving p99 spikes | Add a hash suffix to the partition key for known-hot entities; cache hottest vectors in the feature server |
| Feature drift (input distribution shifts) | PSI between live feature dist and training dist crosses 0.2 | Alert model owner; trigger retraining; the prediction-logging loop is what makes this measurable |
| Late-arriving events corrupt aggregates | Streaming window emits before late data lands | Watermark + allowed lateness; nightly batch recompute is authoritative and corrects the offline store |
| Schema change on a source topic | Debezium/Spark deserialization errors, job failure | Schema registry with backward-compat enforcement; contract test in the producing team's CI |
| Stale model serving after a bad deploy | Online eval metric (e.g. fraud catch rate) drops post-deploy | Shadow/canary the new model version; registry rollback to previous prod stage in one API call |

## Scaling Strategy

**Horizontal — serving.** The online store and feature server scale independently of compute. DynamoDB on-demand absorbs QPS growth automatically; the feature server is stateless and scales behind a load balancer. Batch online gets (one round-trip for the whole vector) keep per-request cost flat as feature count grows.

**Horizontal — compute.** Streaming parallelism is bounded by Kafka partition count — size topics for peak event rate, not current. Batch jobs scale with executor count; the offline Iceberg tables are partitioned by `(entity_type, event_date)` and sorted within partition by `entity_id` so point-in-time joins prune to the relevant date range instead of scanning history.

**Vertical / layout knobs.** Target 128–256 MB Iceberg data files; run compaction (`rewrite_data_files`) nightly to kill the small-file explosion from streaming writes. Sort offline tables on the join key. For the online store, keep the per-entity vector under the item-size limit (400 KB DynamoDB) — split very wide feature views across multiple feature views rather than one fat item.

**Organizational.** The platform owns the registry, stores, and serving path; domain teams own feature *logic* and *models*. The registry's ownership and PII fields make this boundary enforceable: a team can ship features without a platform ticket, but only through the registered, governed path. This is the [data-mesh](../data-mesh/README.md) principle applied to features — domain-owned products on shared, governed infrastructure.

## Cost Considerations

- **Online store is the silent budget killer.** DynamoDB on-demand at 50K QPS reads is expensive; switch high-steady-traffic tables to provisioned capacity with autoscaling, and aggressively TTL features that aren't read. Cache the hottest 1% of entities in the feature server to shave read units.
- **Offline storage.** Iceberg history at 3 PB dominates S3 cost. Lifecycle old snapshots (expire snapshots > 90 days unless pinned to a training run), tier cold partitions to S3 Infrequent Access, and never store raw event-level data in the feature store when the aggregate suffices.
- **Compute.** Run batch feature jobs on spot/preemptible instances — they're idempotent and restartable. Reserve on-demand only for the streaming path, which must not be interrupted. The nightly reconciliation is the largest job; schedule it off-peak.
- **Point-in-time joins** are the most expensive single operation. Partition pruning on `event_date` is the difference between scanning a day and scanning two years — get the partition spec right and this cost stays bounded.
- **Egress.** Co-locate the model server, feature server, and online store in the same region/AZ. Cross-AZ reads at 50K QPS accumulate into a real line item.

## Operational Considerations

**SLOs.** Online feature retrieval: p99 < 10ms, 99.95% availability. Streaming freshness: p95 < 30s. Batch features landed by 06:00. Online/offline consistency: < 0.1% daily mismatch. Each has a dashboard panel and a paging threshold.

**On-call.** The serving path (online store + feature server + model server) is the only tier that pages 24/7 — it's in the request path of revenue/risk decisions. Compute failures page during business hours unless they threaten the morning batch SLA. The on-call rotation is shared platform; domain teams are escalation contacts for feature-logic bugs.

**Runbooks.**
- *Online/offline drift breach:* identify affected feature views from the consistency report, replay the batch materialization to overwrite online from offline, verify mismatch rate recovers.
- *Streaming backlog:* scale executors, confirm watermark advancing; if the topic is the bottleneck, the batch path covers correctness while streaming catches up.
- *Bad model in prod:* `mlflow` registry transition to roll the prod alias back to the previous version; serving picks it up without redeploy.
- *Backfill a new feature:* register it, run the batch job over historical Iceberg data, validate point-in-time correctness on a holdout, then enable online materialization.

**Reviews.** Quarterly review of feature usage (deprecate features no model reads — they're pure cost), PII feature audit with security, and a skew/drift retrospective per production model.

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| No feature store — compute features inline at serving | Few models, simple features, small team | Guarantees training/serving skew; no reuse across models; reimplemented logic everywhere |
| Online-only (no offline history) | Pure real-time, no model retraining | Can't assemble point-in-time training sets; no reproducibility; no drift baseline |
| Flink for streaming features | Need genuine sub-second feature freshness | Forces a second feature implementation → reintroduces skew; only worth it when latency budget is in milliseconds |
| Vendor feature store (Tecton / SageMaker FS) | Want managed end-to-end, can accept lock-in | Locks the most expensive tier (offline data); we keep Iceberg we already own and operate |
| Warehouse-native (Snowflake/Databricks feature tables) | Already all-in on one warehouse, batch-only ML | Online serving latency from a warehouse is too high for sub-10ms decision paths |

## Interview Discussion Notes

- **Lead with the skew problem, not the architecture.** A CTO has seen models that looked great offline and underperformed in prod. The one-sentence pitch: "We compute every feature once, from one definition, and serve the identical value to training and inference — the gap between those two is where most ML projects quietly fail."
- **Name the firewall.** Point-in-time joins preventing label leakage is the detail that signals you've actually shipped this, not read about it. Be ready to explain why a naive join on entity key leaks the future.
- **Own the Lambda tradeoff.** Running batch *and* streaming is complexity you chose deliberately — streaming for freshness, batch as the authoritative reconciliation. Defend why one Spark engine across both is worth the latency floor versus Flink.
- **Quantify the online tier.** p99 < 10ms at 50K QPS, and why that's DynamoDB/Redis and not the lakehouse. Cost-aware: the online store is where the money goes, and you have levers.
- **Close the loop.** Feature/prediction logging back to the offline store is what turns "the model got worse" from a mystery into a PSI number with an owner and a retraining trigger.
- **Governance as an enabler.** Promotion gates and the registry aren't bureaucracy — they're what let domain teams ship models without a central team in the critical path, while keeping PII and lineage enforceable.
