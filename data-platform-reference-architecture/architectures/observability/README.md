# Data Observability

> A control plane that turns pipeline telemetry — freshness, volume, schema, distribution, and lineage — into actionable signals before a stakeholder opens a ticket.

## Problem Statement

The expensive failures on a data platform are rarely loud. A job exits 0, an Airflow DAG goes green, the dashboard renders — and the number is wrong. Three classes of silent failure dominate the postmortems I've run:

- **Freshness rot.** An upstream Kafka Connect task dies, the Iceberg table stops getting MERGEs, but the last partition still serves. Finance sees "yesterday" and assumes it's today. Detected by a VP four days later.
- **Volume collapse / spike.** A source system changes a filter, row counts drop 60%, and every downstream aggregate quietly under-reports. No errors anywhere.
- **Schema and semantic drift.** A producer renames `amount_usd` to `amount` or starts emitting `NULL` for a column that drove a join. The pipeline doesn't crash; it produces plausible garbage.

The business problem: **trust**. Once an executive catches the platform serving stale or wrong data, every number is suspect and every team re-builds its own reconciliation spreadsheet. The technical problem: **detection latency**. With 4,000+ tables and 600+ DAGs, you cannot manually watch anything. You need automated baselines, anomaly detection on a handful of high-signal metrics, and lineage to scope blast radius — wired into the same paging path as service reliability.

This pattern is the observability layer that wraps the [lakehouse](../lakehouse/README.md), [streaming](../streaming/README.md), and [CDC](../cdc/README.md) patterns. It is distinct from [governance](../governance/README.md) (which answers *who can use this data and is it compliant*) — observability answers *is this data correct and on time, right now*.

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Detection latency | Time from incident to alert for a SLA-tier table | < 10 min for freshness, < 30 min for volume/distribution |
| False-positive rate | Alerts that page on-call but are benign | < 5% of paging alerts (tuned per table tier) |
| Coverage | Tables with at least freshness + volume monitors | 100% of Tier-1, 100% of Tier-2, sampled Tier-3 |
| Lineage depth | Column-level lineage for blast-radius scoping | Full DAG, ≤ 2s graph query for 5-hop traversal |
| Metric ingestion scale | Monitor checks per day | ~250K checks/day across ~4K tables |
| Metadata store throughput | Metric writes | ~3K writes/min at peak, 90-day retention raw, 2-year rolled-up |
| Overhead budget | Compute cost of observability vs. platform compute | < 4% of total platform spend |
| MTTR contribution | Reduction in mean-time-to-resolution for data incidents | ≥ 50% vs. ticket-driven baseline |

Non-functional: monitors must run **without scanning full tables** (metadata + sampling first), must degrade gracefully if the metric store is down (checks queue, don't block pipelines), and must never sit on the critical write path of a production job.

## Architecture Diagram

The shape of an observability platform is not Sources→Storage→Consumption. It is a **telemetry collection plane**, a **detection/scoring plane**, a **metadata + lineage graph**, and a **routing plane** — with a feedback loop back into the pipelines being observed.

```mermaid
flowchart LR
    subgraph Observed["Observed Platform (the thing being watched)"]
        ICE[(Iceberg / Delta tables)]
        AF[Airflow / dbt runs]
        KFK[Kafka topics + Connect]
        SPK[Spark / Flink jobs]
    end

    subgraph Collect["Telemetry Collection Plane"]
        MM[Metadata metrics<br/>row count, file count,<br/>last-commit ts from<br/>Iceberg snapshots]
        PROF[Profiling jobs<br/>sampled distribution,<br/>null %, cardinality]
        OTEL[OpenTelemetry SDK<br/>job spans, lag,<br/>shuffle, GC]
        QLOG[Query + access logs]
    end

    subgraph Detect["Detection & Scoring Plane"]
        BASE[Baseline store<br/>seasonal expectations]
        ANOM[Anomaly engine<br/>EWMA / Prophet /<br/>threshold rules]
        DQ[Declarative checks<br/>GE / dbt tests /<br/>SQL assertions]
    end

    subgraph Graph["Metadata + Lineage Graph"]
        CAT[Catalog: owners, tiers,<br/>SLAs, freshness policy]
        LIN[Column-level lineage<br/>blast-radius]
    end

    subgraph Route["Incident Routing Plane"]
        INC[Incident grouping<br/>+ dedup]
        PAGE[PagerDuty / Slack<br/>by owner + tier]
        STATUS[Data status page]
    end

    ICE --> MM
    SPK --> OTEL
    AF --> OTEL
    KFK --> OTEL
    ICE --> PROF
    KFK --> QLOG

    MM --> ANOM
    PROF --> ANOM
    OTEL --> ANOM
    ANOM --> BASE
    BASE --> ANOM
    DQ --> INC
    ANOM --> INC

    CAT --> INC
    LIN --> INC
    INC --> PAGE
    INC --> STATUS
    INC -.circuit-break.-> AF
    LIN -.scope.-> CAT
```

The dotted feedback edge is the part most teams skip and the part that earns trust: a confirmed Tier-1 freshness/quality breach can **circuit-break** the dependent DAG (mark the downstream `gold` table partition as quarantined) rather than propagating bad data.

## Data Flow

1. **Cheap signal first.** For every Iceberg table, a lightweight collector reads the latest snapshot metadata — `committed_at`, `total-records`, `total-data-files`, `total-position-deletes` — from the metadata JSON / `snapshots` metadata table. No data scan. This yields freshness and volume for ~free.
2. **Profiling on a schedule.** Tier-1/2 tables get a sampled profiling job (TABLESAMPLE or partition-scoped) computing null rate, distinct count, min/max, and a histogram for key columns. Runs as a low-priority Spark job off the SLA-critical pool.
3. **Job telemetry.** Spark/Flink jobs emit OpenTelemetry spans and metrics (consumer lag, watermark gap, shuffle spill, task failure count) to an OTel collector → metrics backend.
4. **Baseline + score.** The anomaly engine compares each metric against a seasonal baseline (hour-of-day, day-of-week) using EWMA for fast metrics and Prophet for daily-grain volume. Declarative checks (Great Expectations suites, dbt tests, raw SQL assertions) run in the same pass for hard contracts.
5. **Enrich with graph.** A breach is joined to the catalog (owner, tier, SLA, on-call) and to column-level lineage to compute blast radius — which downstream tables, dashboards, and ML features depend on the broken column.
6. **Group, dedup, route.** Incident grouping collapses a single upstream failure (one Kafka Connect task dying → 40 stale tables) into **one** incident keyed on the root node, so on-call gets one page, not forty.
7. **Act.** Tier-1 incidents page PagerDuty and optionally circuit-break the dependent DAG; lower tiers post to the owning team's Slack and update the internal data status page.
8. **Feedback.** Resolution notes and false-positive flags feed back into per-table threshold tuning and the baseline store.

## Component Explanation

| Component | Role | Ownership | Key Tech |
|-----------|------|-----------|----------|
| Metadata collector | Pulls freshness/volume from table snapshots without scanning data | Platform | Iceberg `snapshots`/`metadata` tables, Spark, Python |
| Profiling engine | Sampled distribution, null %, cardinality on a budget | Platform | Spark `TABLESAMPLE`, Deequ, Great Expectations |
| Job telemetry pipe | Lag, watermark gap, GC, shuffle, failures from running jobs | Platform | OpenTelemetry SDK + Collector, Prometheus / Mimir |
| Anomaly engine | Seasonal baselines + scoring; flags freshness/volume/distribution drift | Platform | EWMA, Prophet, custom rules; runs on Spark/Flink or a service |
| Declarative checks | Hard contracts (not null, unique, FK, accepted values) | Domain teams | dbt tests, Great Expectations, SQL assertions |
| Catalog / metadata graph | Owners, tiers, SLAs, freshness policy per table | Platform + Domain | DataHub / OpenMetadata / Unity Catalog |
| Lineage service | Column-level lineage for blast-radius scoping | Platform | DataHub lineage, OpenLineage from Airflow/dbt/Spark |
| Incident router | Group, dedup, prioritize, page | Platform | PagerDuty, Slack, custom grouping service |
| Data status page | Per-domain freshness/health for consumers | Platform | Internal app over the metric store |

## Technology Choices

Concrete stack I'd stand up, with the trade I'm making:

- **Lineage + catalog: DataHub (or OpenMetadata).** OpenLineage emitters on Airflow, dbt, and Spark give column-level lineage without bespoke parsing. DataHub's graph backend answers 5-hop blast-radius queries fast enough to enrich an incident inline.
- **Freshness/volume: Iceberg metadata, not row scans.** Reading `total-records` and `committed_at` off the latest snapshot is O(1) on metadata and avoids a full-table count that would itself cost more than the platform it's watching.
- **Job telemetry: OpenTelemetry → Prometheus/Mimir + Grafana.** Vendor-neutral instrumentation; the same OTel pipeline already carries service metrics, so data jobs land in the same panes as the rest of SRE.
- **Profiling: Deequ / Great Expectations on sampled data.** Deequ for JVM-native Spark profiling at scale, GE where analysts want to author checks in YAML/Python.
- **Anomaly scoring: EWMA + Prophet, not a heavy ML platform.** Seasonal volume needs Prophet; fast metrics (lag, freshness) need EWMA with a guard band. Both are explainable to on-call at 3 a.m., which a black-box model is not.

What I rejected and why:

| Rejected | Why |
|----------|-----|
| Managed observability SaaS (Monte Carlo / Bigeye) as the *only* layer | Excellent for fast coverage and a great default for small teams, but at 4K tables the per-table pricing and the inability to circuit-break our own DAGs pushed me to a hybrid: SaaS for breadth, in-house for Tier-1 enforcement and the feedback loop. |
| Full-table row counts for freshness | Cost scales with data, not with signal. Metadata gives the same answer for free. |
| Logging-only observability (parse Spark logs) | Logs tell you a job ran; they don't tell you the *output distribution* shifted. Distribution drift is invisible in logs. |
| A single global anomaly threshold | Tier-3 dev tables and Tier-1 revenue tables cannot share a threshold; you either page constantly or miss the real one. |

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Metadata-first freshness | Near-zero cost, scales to all tables | Can't catch *within-partition* corruption — needs profiling to complement |
| Sampled profiling | Bounded, predictable compute | Misses rare-value anomalies in the unsampled tail |
| Circuit-break dependent DAGs on Tier-1 breach | Stops bad data propagating; protects trust | A false positive halts a pipeline — requires high-precision Tier-1 rules and a fast manual override |
| Incident grouping by lineage root | One page per root cause, not per symptom | Mis-attributed root cause can hide a second, independent failure |
| Hybrid SaaS + in-house | Breadth fast, depth where it matters | Two systems to operate; reconciliation of "who owns this alert" |
| EWMA/Prophet over ML model | Explainable, cheap, tunable | Won't catch complex multivariate anomalies a model might |

## Failure Modes

| Failure | Detection signal | Mitigation |
|---------|-----------------|------------|
| The observability platform itself is down | Heartbeat metric missing in metrics backend; dead-man's-switch alert | Dead-man's-switch (alert if *no* metrics arrive in N min); checks queue rather than block pipelines |
| Alert storm from one upstream failure | 40+ incidents within 60s sharing a lineage ancestor | Lineage-root grouping + dedup window collapses to one incident |
| Baseline poisoned by a bad backfill | Anomaly engine "learns" the bad value as normal; future real breaches missed | Backfills tagged in metadata are excluded from baseline training; manual baseline reset runbook |
| False-positive paging fatigue | Acknowledged-but-benign rate climbs past 5% for a table | Per-table threshold tuning from resolution feedback; auto-demote noisy monitors to Slack-only |
| Lineage stale after a refactor | Blast-radius scoping points at deleted/renamed tables | OpenLineage emitted on every run; reconcile lineage age, alert if a Tier-1 table's lineage is > 24h stale |
| Schema drift not caught (additive change) | New column appears; no monitor exists for it | Schema-diff monitor on table metadata flags new/dropped/retyped columns regardless of declared checks |
| Profiling job starves SLA pipelines | Profiling job queued on the critical pool; SLA jobs slip | Profiling pinned to a separate, preemptible low-priority pool/queue |

## Scaling Strategy

**Horizontal.** The collection plane is embarrassingly parallel — shard table monitors across workers by catalog namespace. The anomaly engine scales as a Spark/Flink job partitioned by table tier. The metric store (Prometheus/Mimir or a time-series table in Iceberg) scales by sharding on `metric_name + table_id`.

**Vertical / efficiency knobs.**
- Tier-driven check frequency: Tier-1 every 5 min, Tier-2 every 30 min, Tier-3 daily. This is the single biggest cost lever.
- Metadata-first ordering: only run profiling when the cheap freshness/volume check already looks off, or on a fixed sampled schedule.
- Roll up raw metrics to hourly after 7 days, daily after 90; keep raw only for the trailing window the anomaly engine needs.

**Organizational.** Push declarative checks and SLA/tier declarations into the owning domain's repo as code (dbt tests, a `table.yml` with `tier` and `freshness_sla`). Platform owns the engine and the routing; domains own *what good looks like* for their tables. This is the same federated split used in the [data-mesh](../data-mesh/README.md) pattern and is what keeps a single platform team from becoming the bottleneck for 4K tables.

## Cost Considerations

- **Storage.** Raw metric retention dominates if you keep everything at full grain. The 7-day-raw / hourly-rollup / daily-after-90 schedule cuts metric storage by ~85% with no loss of anomaly-detection fidelity.
- **Compute.** Profiling is the expensive part. Sampling (`TABLESAMPLE BERNOULLI(1)`), partition-scoping to the latest partition, and pinning to spot/preemptible workers keeps it bounded. Metadata-only freshness/volume is effectively free.
- **Egress / cross-account.** Run collectors in the same account/region as the data; pulling Iceberg metadata cross-region for 4K tables adds up. Co-locate the metric store with the collectors.
- **SaaS line item.** If using a managed tool for breadth, scope it to the tables that don't justify in-house monitors; per-table pricing on 4K tables is the cost that surprises people.
- **Budget guardrail.** Track observability compute as its own cost-center tag and hold it under the 4% overhead budget. If observability costs more than 4% of platform spend, you're scanning data you should be reading from metadata. This ties into the [FinOps](../finops/README.md) pattern's per-domain attribution.

## Operational Considerations

**SLOs (the observability platform's own).**
- Freshness alert latency p95 < 10 min for Tier-1.
- Paging false-positive rate < 5% per table tier (reviewed monthly).
- Dead-man's-switch: page if zero metrics ingested in 15 min.

**Runbooks.**
- *Stale Tier-1 table:* check the lineage root incident first (is this a symptom?), confirm upstream Connect/Spark job health, decide circuit-break vs. let-flow, post to status page.
- *Alert storm:* confirm grouping collapsed to one root; if not, the lineage graph is stale — trigger lineage reconcile.
- *Baseline reset:* after a sanctioned backfill or intentional volume shift, run the baseline-reset job for the affected tables so the engine doesn't either learn the spike or page on it.
- *Monitor demotion:* a Tier-1 monitor exceeding the false-positive budget gets auto-demoted to Slack-only and flagged for re-tuning, not silently muted.

**On-call.** Data incidents route through the *owning domain's* rotation, with platform on a secondary escalation for engine/infra failures. The page payload carries owner, tier, blast radius (downstream tables + dashboards), and the suspected root node — so the responder starts with context, not a table name.

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| Pure managed SaaS (Monte Carlo, Bigeye, Anomalo) | Small/medium platform, fast time-to-value, no platform team to build it | Per-table cost at 4K+ tables; can't circuit-break our own DAGs; limited control over the feedback loop |
| dbt tests + Elementary only | dbt-centric warehouse shop; checks live with transforms | No streaming/Kafka coverage, no metadata-graph blast radius, weak on seasonal anomaly detection |
| Log-and-dashboard only (Grafana on job logs) | Tiny team, mostly cares "did the job run" | Catches crashes, blind to silent correctness failures (the expensive ones) |
| Heavy ML anomaly platform | Multivariate, high-cardinality metric estate with a dedicated ML-ops team | Opaque at 3 a.m.; tuning and explainability cost outweighs benefit for freshness/volume signals |
| WAP (write-audit-publish) only | You can afford to gate every write behind a full validation | Gating is preventive, not observational — you still need detection for drift that passes the gate; best used *with* this pattern |

## Interview Discussion Notes

How I'd present this to a CTO:

- **Frame it as trust, not tooling.** "The cost isn't the outage; it's the quarter after, when every team rebuilds its own reconciliation because they stopped trusting the platform. This buys back trust and pays for itself in MTTR." Lead with the 50% MTTR target and the 4% overhead ceiling.
- **The non-obvious insight: freshness is free.** Most people reach for full-table counts. Reading Iceberg snapshot metadata gives freshness and volume at O(1) metadata cost — that's what makes 100% Tier-1 coverage affordable.
- **The thing that earns trust: the feedback loop + circuit-break.** Detection alone is table stakes. The differentiator is grouping by lineage root (one page, not forty) and circuit-breaking Tier-1 propagation so bad data stops at the boundary instead of reaching the executive dashboard.
- **Be honest about the false-positive tax.** I'd name the 5% paging budget explicitly and the auto-demotion mechanism — a CTO has lived through alert fatigue and will trust the design more for acknowledging it.
- **The build-vs-buy answer is "both."** SaaS for breadth, in-house for Tier-1 enforcement. Pretending you'll build everything at 4K tables is how the project dies; pretending SaaS alone gives you DAG-level control is how trust dies.
- **One war story.** A Kafka Connect task died silently; 40 gold tables went stale; finance caught it before we did. The permanent fix was metadata-based freshness on every table + lineage-root incident grouping, so the *next* such failure was one page within 8 minutes, scoped to the root, before any consumer noticed.
