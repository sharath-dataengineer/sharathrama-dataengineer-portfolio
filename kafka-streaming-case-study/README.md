# Real-Time Kafka Streaming Pipelines — Peak-Load Analytics at Scale

> Anonymized production case study. Employer, system, and product names removed. Figures are representative of production workloads.

---

## TL;DR

- **Domain:** The company processes millions of transactions per day, with a sharp volume spike during peak season (think: annual filing deadlines). Business and product stakeholders needed near-real-time visibility into these transactions — not yesterday's batch numbers.
- **The data problem:** Batch pipelines refreshing every few hours could not answer "what is happening right now?" during peak. Leadership, operations, and product teams — 100+ stakeholders — were making decisions on stale data during the highest-stakes window of the year.
- **What I built:** Kafka-based streaming pipelines processing millions of daily transactions with **sub-5-minute end-to-end latency**, powering near-real-time analytics dashboards across product, analytics, and leadership teams — with full DQ gates on the streaming layer.
- **The hard parts:** Peak-load handling without SLA breach, exactly-once delivery across Kafka → Spark → warehouse, inline DQ on a continuous stream, and schema evolution without pipeline downtime.
- **Outcome:** 100+ stakeholders moved from hourly-batch dashboards to sub-5-minute-latency views during peak season. Data incident rate reduced 50% after streaming DQ gates were applied.

---

## 1. The Business Problem

Peak season at this company is not a gradual ramp. Volume spikes sharply and the business needs to react in near-real-time: operations teams monitoring transaction throughput, product teams watching funnel conversion, leadership tracking revenue pacing against targets. A batch pipeline refreshing every 2–4 hours cannot answer "is something wrong right now?" at 9 AM on a filing deadline day.

The specific questions that could not be answered with batch:

- Is transaction processing throughput trending below expected for this hour?
- Has error rate on a specific transaction type spiked in the last 10 minutes?
- Are we pacing to hit the daily target, based on what we've seen so far today?

> These are not analytical questions — they are operational ones. The answer needs to be fresh enough to act on. Hourly-stale data is not fresh enough.

---

## 2. Why It Was Hard

| Challenge | Why it's hard | How it was solved |
|---|---|---|
| **Peak-load volume spikes** | Transaction volume during peak is 5–8× the daily average. A pipeline sized for normal load falls behind during the spike, breaching the 5-minute SLA. | Kafka topic partition count sized for peak throughput; Spark Structured Streaming trigger interval tuned per micro-batch; consumer group lag monitored continuously. |
| **Exactly-once semantics** | A transaction counted twice in a revenue dashboard is worse than a late number. Spark Structured Streaming + Kafka offset checkpointing provides at-least-once; idempotent writes to the warehouse enforce exactly-once. | Checkpoint-based offset management in Spark; idempotent upsert on business key at the sink layer. |
| **Inline data quality** | You cannot pause a stream to run a DQ check. Bad data from an upstream system must be caught and quarantined without stopping the pipeline. | Row-level validation rules applied inline during stream processing; failed rows routed to a quarantine topic with full context; alerting on quarantine volume thresholds. |
| **Schema evolution** | Source systems change their event schema without coordination. A hard schema mismatch crashes the stream. | Schema registry with compatibility enforcement; forward-compatible schema evolution policy; soft-fail on unknown fields rather than hard crash. |
| **SLA monitoring** | The 5-minute latency target is meaningless without measurement. Consumer lag is a proxy, not the ground truth. | End-to-end event timestamp tracked from Kafka produce time to warehouse write time; p95 latency monitored per pipeline; SLA breach alert fires before the next micro-batch. |
| **Backfill without replay chaos** | When a pipeline falls behind during peak, replaying the backlog at full speed can overwhelm the sink. | Throttled replay mode: backfill runs at 2× normal throughput, not unrestricted, to protect downstream systems. |

---

## 3. Architecture

```mermaid
flowchart LR
    subgraph Sources["Transaction Sources"]
        T1[Transaction Events\nKafka Producer]
        T2[Status Updates\nKafka Producer]
        T3[Error Events\nKafka Producer]
    end

    subgraph Kafka["Kafka Cluster"]
        K1[transactions topic\nN partitions]
        K2[status-updates topic]
        K3[errors topic]
        KQ[quarantine topic\nfailed DQ rows]
    end

    subgraph Processing["Spark Structured Streaming"]
        SS[Micro-batch\nprocessor]
        DQ[Inline DQ\nvalidation]
        AGG[Aggregations\nwindowed + tumbling]
    end

    subgraph Sink["Analytics Sink"]
        RS[Redshift\nnear-real-time tables]
        S3[S3\nraw stream archive]
    end

    subgraph Dashboards["Dashboards (sub-5min latency)"]
        OPS[Operations\nThroughput & errors]
        PROD[Product\nFunnel & conversion]
        LEAD[Leadership\nRevenue pacing]
    end

    subgraph Monitoring["SLA Monitoring"]
        LAG[Consumer lag\nalert]
        LAT[End-to-end latency\np95 tracker]
        QRT[Quarantine volume\nalert]
    end

    T1 --> K1
    T2 --> K2
    T3 --> K3

    K1 --> SS
    K2 --> SS
    K3 --> SS

    SS --> DQ
    DQ -->|pass| AGG
    DQ -->|fail| KQ

    AGG --> RS
    AGG --> S3

    RS --> OPS & PROD & LEAD

    SS --> LAG
    SS --> LAT
    KQ --> QRT
```

### Key Design Decisions

**Micro-batch interval tuning.** Spark Structured Streaming's trigger interval was tuned per pipeline based on downstream SLA and source volume. High-volume transaction pipelines ran at 60-second intervals during normal load, dropping to 30-second intervals during peak (auto-detected via Kafka lag threshold). Lower-priority status pipelines ran at 5-minute intervals.

**Partition sizing for peak.** Kafka topic partition count was sized for peak throughput, not average. Over-partitioning at average load is cheap. Under-partitioning at peak causes consumer lag that compounds. Partition count was set so that at peak throughput each partition handled ≤ N MB/s — within Spark executor throughput comfort zone.

**Idempotent sink writes.** The warehouse layer used upsert semantics keyed on transaction ID + event timestamp. A micro-batch replayed twice produces the same result as processed once. This is the only safe way to handle Spark job restarts during peak.

---

## 4. Data Quality on a Stream

DQ on batch is straightforward: run checks after the load, block promotion on failure. DQ on a stream requires a different posture — you cannot stop the stream to investigate. The approach used here:

**Row-level validation inline:** Each micro-batch applied validation rules before aggregation:
- Required fields present and typed correctly
- Transaction amounts within expected range (statistical bounds, not hard limits)
- Event timestamps within an acceptable skew window (late data handled separately)
- Source system identifier maps to a known system

**Route, don't drop:** Failed rows were routed to a quarantine Kafka topic with the original row + the validation failure reason. This preserved the data for investigation without polluting the analytics tables.

**Quarantine volume as a signal:** A sudden spike in quarantine volume (e.g., >1% of rows failing within a micro-batch) triggered an immediate alert — often the first signal that an upstream system had changed its schema or was producing malformed events.

**Outcome:** Streaming DQ gates reduced data incidents on the analytics layer by 50%. Before the gates, bad data from upstream systems would silently land in dashboards and be discovered by stakeholders hours later. After, the quarantine alert typically fired within 2 micro-batches (2 minutes) of an upstream schema change.

---

## 5. Peak Load — What Actually Happened

Peak season volume spikes are predictable in direction but not in magnitude. The pipeline was sized for a 6× average volume spike based on prior-year data. Actual peaks sometimes exceeded that.

**The failure mode without proper sizing:** Consumer lag accumulates faster than processing clears it. A 60-second micro-batch takes 90 seconds to process at 1.5× volume. Lag compounds. By the time the team notices, the pipeline is 20 minutes behind with no path back to SLA without a restart.

**Mitigations in place:**
- Consumer lag monitoring with alert thresholds at 2 minutes and 5 minutes (SLA boundary)
- Spark executor count auto-scaled via EMR managed scaling tied to lag metric
- A manual "peak mode" configuration that doubled trigger frequency and increased executor memory — activatable via config change, no code deploy

**What this meant in practice:** During the highest-volume peak window, the pipeline stayed within the 5-minute SLA. On one occasion a batch took 6.5 minutes due to an unexpectedly large volume spike — the alert fired, the team acknowledged, and the pipeline self-corrected within two batches as EMR scaling kicked in.

---

## 6. Scale & Shape *(representative)*

| Dimension | Figure |
|---|---|
| Peak transaction volume | Millions of events/day; 5–8× spike during peak season |
| End-to-end latency SLA | Sub-5 minutes (p95) |
| Micro-batch interval | 30–60 seconds (tuned by load) |
| Kafka topic partitions | Sized for peak throughput per topic |
| Downstream stakeholders | 100+ across product, analytics, operations, leadership |
| DQ quarantine rate (steady state) | < 0.1% of rows |
| Data incident reduction | 50% after streaming DQ gates applied |
| Pipeline test coverage (streaming layer) | Lifted from ~30% to >90% |

---

## 7. What This Complements

The streaming layer fed near-real-time operational views. The batch layer — documented in [enterprise-data-foundation](../enterprise-data-foundation/) — fed the governed analytical marts: attribution, funnel reporting, and executive dashboards that needed auditable, DQ-gated data rather than freshness.

These are not competing approaches. They serve different questions:

| Question type | Answered by |
|---|---|
| "What is happening right now?" | Streaming layer (sub-5 min) |
| "What happened yesterday and why?" | Batch mart (daily, DQ-gated) |
| "Did a recommendation convert to revenue?" | Batch attribution (7-day window) |
| "Is error rate spiking this hour?" | Streaming layer |

The streaming pipeline monitored by the same [pipeline-health-monitor](../pipeline-health-monitor/) that monitors the batch pipelines — same SparkListener, same risk prediction, same LLM advisory.

---

## 8. What I Would Build Next

- **Exactly-once to Iceberg:** Current idempotent upsert to Redshift works but requires careful key management. Iceberg's MERGE INTO with ACID semantics would simplify this and open up time-travel for debugging late-arriving data.
- **Schema registry enforcement at producer:** Currently schema validation happens at the consumer (Spark). Moving enforcement to the schema registry at the producer side catches malformed events before they hit Kafka — faster feedback loop for upstream teams.
- **Streaming-to-batch reconciliation:** The streaming layer and the batch mart occasionally diverge by small amounts (late data, restatements). A daily reconciliation check comparing streaming aggregates to batch totals for the prior day would catch drift before it reaches dashboards.
- **Unified SLA tracking across batch and streaming:** Currently batch SLAs and streaming SLAs are monitored separately. A single platform view — "all pipelines, batch and streaming, against their SLA" — would reduce the cognitive load on on-call.

---

<sub>Anonymized production case study · Apache Kafka · Spark Structured Streaming · near-real-time analytics · peak-load handling · streaming DQ</sub>
