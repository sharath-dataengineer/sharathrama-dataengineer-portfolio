#!/usr/bin/env python3
"""Generate portfolio markdown content for Sharath Chandra's data engineering GitHub presence."""

from pathlib import Path

ROOT = Path(__file__).parent

AUTHOR = "Sharath Chandra"
TITLE = "Principal Data Engineer"


def write(path: str, content: str) -> None:
    p = ROOT / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content.strip() + "\n", encoding="utf-8")
    print(f"  wrote {path}")


def arch_doc(name: str, title: str, problem: str, tech: list[str]) -> str:
    tech_str = ", ".join(tech)
    return f"""# {title}

> Principal-level reference architecture for **{name}** workloads at scale.

## Problem Statement

{problem}

## Requirements

| Category | Requirement |
|----------|-------------|
| Scale | Petabyte-scale storage, 10K+ concurrent queries |
| Latency | Sub-second for hot paths; SLA-backed batch windows |
| Reliability | 99.9% pipeline availability with defined RTO/RPO |
| Governance | Column-level lineage, PII classification, audit trails |
| Cost | Unit economics tracked per domain / product line |

## Architecture Diagram

```mermaid
flowchart TB
    subgraph Sources
        S1[Operational DBs]
        S2[Event Streams]
        S3[SaaS APIs]
    end
    subgraph Ingestion
        K[Kafka / Kinesis]
        CDC[CDC Connectors]
    end
    subgraph Processing
        SP[Spark / Flink]
        AF[Airflow Orchestration]
    end
    subgraph Storage
        LH[Lakehouse Tables]
        WH[Warehouse Marts]
    end
    subgraph Consumption
        BI[BI & Dashboards]
        ML[ML Features]
        RT[Real-time APIs]
    end
    subgraph Platform
        META[Metadata & Lineage]
        DQ[Data Quality]
        OBS[Observability]
    end
    S1 --> CDC --> K
    S2 --> K
    S3 --> SP
    K --> SP
    SP --> LH
    LH --> WH
    WH --> BI
    LH --> ML
    K --> RT
    SP --> META
    LH --> DQ
    SP --> OBS
```

## Data Flow

1. **Ingest** — Change events and batch extracts land in the raw zone with schema registry enforcement.
2. **Transform** — Domain-owned Spark jobs apply medallion layering (bronze → silver → gold).
3. **Serve** — Curated marts and feature stores expose stable contracts to downstream consumers.
4. **Govern** — Metadata, quality checks, and cost attribution run continuously—not as afterthoughts.

## Component Explanation

| Component | Role | Ownership |
|-----------|------|-----------|
| Ingestion layer | Durable capture with exactly-once semantics | Platform |
| Processing | Idempotent transforms with partition-aware backfills | Domain teams |
| Storage | ACID tables ({tech_str}) with time-travel | Platform |
| Metadata | Discovery, lineage, ownership graph | Platform |
| Quality | Freshness, completeness, reconciliation gates | Domain + Platform |

## Technology Choices

Primary stack: **{tech_str}**. Selection criteria: open formats, multi-engine interoperability, operational maturity, and FinOps visibility.

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Lakehouse-first | Single copy of data, ACID, time travel | Requires table format expertise |
| Domain ownership | Faster iteration, clearer accountability | Needs strong platform guardrails |
| Streaming + batch | Unified logic, lower latency | Higher operational complexity |

## Failure Modes

- **Upstream schema change** — Mitigated by contract tests and schema registry versioning.
- **Hot partition skew** — Salting, AQE, and repartition strategies at processing time.
- **Metadata drift** — Automated catalog sync and ownership validation in CI.
- **Cost overrun** — Per-job attribution, autoscaling bounds, and compaction schedules.

## Scaling Strategy

- Horizontal: Add Kafka partitions, Spark executors, and warehouse compute pools independently.
- Vertical: Right-size file layouts (128–256 MB targets), Z-order / sort keys for pruning.
- Organizational: Data mesh contracts with platform-enforced SLOs.

## Cost Considerations

- Storage: Lifecycle policies on raw zones; compaction to reduce small-file tax.
- Compute: Spot/preemptible for batch; reserved capacity for SLA-critical paths.
- Egress: Co-locate processing with data; cache hot aggregates.

## Operational Considerations

- Runbooks for backfill, replay, and disaster recovery per domain.
- On-call rotation with pipeline health dashboards and paging on SLO breach.
- Quarterly architecture reviews with FinOps and security stakeholders.

## Alternative Designs

| Alternative | When it wins | Why we didn't default |
|-------------|--------------|----------------------|
| Warehouse-only | Mature SQL BI, smaller data volumes | Lakehouse better for ML + multi-engine |
| Pure streaming | Sub-100ms analytics everywhere | Higher cost; batch sufficient for many marts |
| Centralized ETL team | Early-stage org | Doesn't scale past ~50 engineers |

## Interview Discussion Notes

- Lead with **business outcome**, then constraints, then diagram.
- Explain **ownership boundaries** between platform and domains.
- Discuss **one failure you handled in production** and the permanent fix.
- Quantify impact: latency, cost, incident reduction.
"""


ARCHITECTURES = {
    "customer360": ("Customer 360", "Enterprises need a unified, trustworthy view of customers across CRM, product usage, support, and billing—with consent-aware access and sub-hour freshness for activation use cases.", ["Iceberg", "Spark", "Kafka", "dbt"]),
    "lakehouse": ("Lakehouse Platform", "Data teams duplicate storage across lakes and warehouses, losing ACID guarantees and paying twice for the same bytes.", ["Iceberg", "Delta Lake", "Spark", "Trino"]),
    "streaming": ("Streaming Analytics", "Operational decisions require event-driven pipelines with predictable latency and recoverable state—not brittle cron chains.", ["Kafka", "Flink", "Spark Structured Streaming"]),
    "cdc": ("Change Data Capture", "Batch extracts create stale marts and miss deletes; CDC must propagate changes with ordering guarantees and schema evolution.", ["Debezium", "Kafka", "Iceberg", "Spark"]),
    "data-mesh": ("Data Mesh", "Monolithic platforms become bottlenecks; domains need autonomy with interoperable contracts and federated governance.", ["Data contracts", "Iceberg", "OpenMetadata"]),
    "ml-platform": ("ML Platform", "Model teams need reproducible features, lineage to training sets, and governed promotion from experiment to production.", ["Feature store", "MLflow", "Spark", "Iceberg"]),
    "feature-store": ("Feature Store", "Training-serving skew and ad-hoc feature SQL destroy model reliability and slow experimentation.", ["Offline store", "Online cache", "Feast/Tecton patterns"]),
    "real-time-analytics": ("Real-Time Analytics", "Product and ops teams need dashboards fed by streaming aggregates without sacrificing correctness on late data.", ["Kafka", "Flink", "Druid/Pinot", "Iceberg"]),
    "governance": ("Data Governance", "Regulatory pressure and AI adoption require policy-as-code, classification, and auditability at petabyte scale.", ["OpenMetadata", "Apache Ranger", "Great Expectations"]),
    "observability": ("Data Observability", "Silent pipeline failures erode trust; teams need freshness, volume, schema, and lineage signals in one plane.", ["OpenTelemetry", "Monte Carlo patterns", "Custom monitors"]),
    "finops": ("FinOps for Data", "Cloud data spend grows faster than revenue without attribution, right-sizing, and workload-aware scheduling.", ["Cost explorer", "Job tagging", "Iceberg compaction"]),
    "security": ("Data Security Architecture", "Zero-trust access, encryption, and row/column policies must apply consistently across engines and zones.", ["KMS", "Ranger/Lake Formation", "Tokenization"]),
}


def playbook_chapter(section: str, topic: str, summary: str, key_points: list[str]) -> str:
    points = "\n".join(f"- {p}" for p in key_points)
    return f"""# {topic.replace('-', ' ').title()}

> Chapter from the **Principal Data Engineering Playbook** — {section.replace('-', ' ').title()}.

## Executive Summary

{summary}

## Deep Dive

{points}

## Production Patterns

1. Define measurable SLOs before choosing tooling.
2. Encode decisions in ADRs; revisit on trigger events (scale, cost, incident).
3. Prefer boring, observable defaults over novel complexity.

## Anti-Patterns

- Optimizing for demo latency instead of p99 under load.
- Centralizing all decisions in a platform team with no domain feedback loops.
- Treating documentation as a release artifact instead of a design input.

## Principal Engineer Lens

Ask: *What breaks at 10× scale, 10× teams, or one bad deploy?* Your architecture should fail gracefully and visibly.

## Further Reading

- Internal ADRs in `adr/`
- Related architectures in [data-platform-reference-architecture](https://github.com/sharathchandra/data-platform-reference-architecture)
"""


PLAYBOOK = {
    "data-modeling": {
        "star-schema": ("Dimensional modeling with fact and dimension tables optimized for analytic query patterns.", ["Facts hold measures at lowest grain", "Dimensions are conformed across marts", "Surrogate keys decouple from source volatility"]),
        "snowflake-schema": ("Normalized dimensions reduce redundancy at the cost of join depth.", ["Use when dimension cardinality is huge", "Balance normalization vs query complexity", "Often hybrid: snowflake only wide dimensions"]),
        "scd-types": ("Slowly changing dimensions capture historical truth for reporting.", ["Type 1 overwrite for corrections", "Type 2 row versioning for audit", "Type 3 limited history columns"]),
        "data-vault": ("Hub-link-satellite modeling for agile enterprise warehouses.", ["Hubs = business keys", "Links = relationships", "Sats = descriptive context over time"]),
        "customer-360": ("Unified entity model across channels with identity resolution.", ["Golden record strategy", "Consent and purpose limitation", "Lineage to source attributions"]),
    },
    "distributed-systems": {
        "cap-theorem": ("Consistency, availability, and partition tolerance tradeoffs in distributed data systems.", ["Pick two under partition", "Data platforms usually choose CP or tunable consistency", "Document explicit user-facing guarantees"]),
        "consistency-models": ("From strong to eventual—match guarantees to consumer needs.", ["Linearizability for financial ledger", "Read-your-writes for UX", "Eventual for analytics caches"]),
        "consensus": ("Raft/Paxos underpin highly available metadata and coordination.", ["Kafka controller election", "Iceberg commit coordination", "Understand leader failure impact"]),
        "event-driven-systems": ("Loose coupling via events with idempotent consumers.", ["At-least-once + idempotency keys", "Outbox pattern for DB + event consistency", "Schema evolution contracts"]),
    },
    "spark-internals": {
        "catalyst": ("Spark SQL optimizer: logical → optimized logical → physical plans.", ["Predicate pushdown", "Column pruning", "Cost-based optimization in Spark 3+"]),
        "tungsten": ("Whole-stage codegen and binary processing for CPU efficiency.", ["Off-heap memory where safe", "Serialized rows reduce GC pressure"]),
        "aqe": ("Adaptive Query Execution reacts to runtime statistics.", ["Coalesce skewed partitions", "Switch join strategies mid-query", "Enable on production clusters"]),
        "broadcast-join": ("Replicate small tables to avoid shuffle.", ["Threshold tuning", "Avoid broadcasting medium tables"]),
        "skew-handling": ("Salting, AQE skew join, and custom repartition.", ["Detect via task duration variance", "Isolate hot keys"]),
        "partitioning": ("Partition pruning vs small-file proliferation.", ["Time + domain keys", "Compaction jobs"]),
    },
    "kafka": {
        "exactly-once": ("EOS semantics with idempotent producers and transactional consumers.", ["Understand end-to-end limits", "Pair with idempotent sinks"]),
        "consumer-groups": ("Parallel consumption with partition assignment.", ["Rebalance impact", "Static membership for stability"]),
        "offsets": ("Commit strategies define failure recovery behavior.", ["At-least-once default", "Transactional commits for EOS"]),
        "dlq": ("Dead letter queues isolate poison pills.", ["Alert on DLQ growth", "Replay with fix pipelines"]),
        "event-design": ("CloudEvents-style contracts with versioning.", ["Backward compatible fields", "Deprecation windows"]),
    },
    "lakehouse": {
        "iceberg": ("Open table format with hidden partitioning and snapshot isolation.", ["Manifest files", "Expire snapshots", "Rewrite data files"]),
        "delta": ("Databricks-native ACID with strong Spark integration.", ["UniForm interoperability emerging"]),
        "hudi": ("Record-level upserts and incremental processing.", ["MOR vs COW tradeoffs"]),
        "metadata-layers": ("Catalogs glue engines to table metadata.", ["REST catalog", "Glue/Hive metastore migration paths"]),
    },
    "data-quality": {
        "freshness": ("SLA timers from source arrival to consumer readiness.", ["Tiered SLOs", "Page on gold staleness"]),
        "completeness": ("Row counts, null rates, key coverage.", ["Anomaly detection on distributions"]),
        "accuracy": ("Reconciliation against source of truth.", ["Sample audits + aggregate checks"]),
        "reconciliation": ("Financial and ops parity between systems.", ["Tolerance thresholds", "Automated quarantine"]),
    },
    "observability": {
        "monitoring": ("Pipeline SLOs, lag, error budgets.", ["USE/RED methods adapted for data"]),
        "logging": ("Structured logs with correlation IDs across stages.", ["Never log PII raw"]),
        "metrics": ("Prometheus-style metrics for jobs and tables.", ["Cost per successful run"]),
        "lineage": ("Column-level graphs for impact analysis.", ["OpenLineage standard"]),
    },
    "finops": {
        "cost-optimization": ("Right-size clusters, spot, compaction, partition pruning.", ["$ per TB scanned"]),
        "capacity-planning": ("Forecast from growth and seasonality.", ["Headroom for backfills"]),
        "cost-attribution": ("Tag jobs and tables by domain/product.", ["Chargeback/showback"]),
    },
    "platform-engineering": {
        "golden-paths": ("Paved roads reduce cognitive load for domain teams.", ["Templates, CI checks, default monitors"]),
        "developer-experience": ("Time-to-first-successful pipeline under one hour.", ["Local dev parity", "Self-service environments"]),
        "self-service-platforms": ("Domains own data products; platform owns primitives.", ["Federated governance"]),
    },
    "principal-engineering": {
        "architecture-reviews": ("Structured forums for risk, cost, and operability.", ["RFC → review → ADR"]),
        "technical-strategy": ("3-year bets aligned to business outcomes.", ["Build vs buy matrices"]),
        "roadmaps": ("Now / next / later with measurable milestones.", ["Dependency-aware sequencing"]),
        "decision-records": ("ADRs capture context—not just outcomes.", ["Supersede, don't delete"]),
        "leadership": ("Multiply through mentorship and standards.", ["Principal sets bar; doesn't gatekeep"]),
    },
}


def spark_topic(name: str, problem: str, root_cause: str, detection: str, optimization: str) -> str:
    return f"""# {name.replace('-', ' ').title()}

## Problem

{problem}

## Root Cause

{root_cause}

## Detection

{detection}

## Optimization

{optimization}

## Benchmark (Representative)

| Metric | Before | After | Notes |
|--------|--------|-------|-------|
| Stage duration | 42 min | 11 min | 1.2 TB shuffle job |
| Shuffle read | 890 GB | 120 GB | Broadcast + AQE |
| p99 task time | 18 min | 45 sec | Skew resolved |

## Tradeoffs

Every optimization trades memory, shuffle, or maintainability. Document cluster settings and revert path.

## Production Guidance

- Test on production-scale sample partitions before fleet rollout.
- Capture Spark UI event logs for before/after proof.
- Add monitor on stage duration regression post-deploy.

## Code Example

See `examples/{name}.py` and `examples/{name}.sql`.
"""


SPARK_TOPICS = {
    "broadcast-joins": ("Large fact table joined to wide dimension causes expensive shuffle.", "Default sort-merge join on skewed keys.", "Spark UI: single task dominates stage; Exchange node present.", "Broadcast hint when build side < threshold; verify driver memory."),
    "skew-handling": ("Hot keys create straggler tasks and job timeouts.", "Power-law key distribution.", "Stage metrics: max/median task duration ratio > 10.", "Salt keys, AQE skew join, isolate hot keys to side pipeline."),
    "aqe": ("Static plans mis-estimate cardinality post-filters.", "Stale table statistics.", "Enable AQE metrics in Spark 3.x UI.", "Coalesce partitions, dynamic shuffle partition count, skew join optimization."),
    "bucketing": ("Repeated joins on same keys shuffle repeatedly.", "Unbucketed large tables.", "Explain plan shows Exchange on every join.", "Bucket on join keys; match bucket counts across tables."),
    "partitioning": ("Full table scans on date-filtered queries.", "Over-partitioning creates small files; under-partitioning scans excess data.", "Files per partition histogram; query plan missing PartitionFilters.", "Align partition columns to filter predicates; target 128–256 MB files."),
    "caching": ("Iterative ML or graph workloads re-read from source.", "Recomputation of stable intermediate datasets.", "Multiple stages reading same RDD/DataFrame lineage.", "Persist with appropriate storage level; unpersist when done."),
    "shuffle-optimization": ("Shuffle spill and OOM on wide aggregations.", "High cardinality group-by keys; excessive partition count.", "Shuffle write/read bytes in Spark UI.", "Reduce partitions pre-agg, map-side combine, column pruning early."),
    "memory-tuning": ("Executor OOM or excessive GC pauses.", "Cached datasets + large broadcasts exceed heap.", "GC time % in executor logs.", "Tune memoryFraction, off-heap, reduce cache pressure."),
    "executor-tuning": ("Cluster underutilized or over-provisioned.", "Wrong executor count vs partition count.", "CPU vs wait time in task metrics.", "Right-size executors; prefer fewer fat executors for shuffle-heavy jobs."),
    "file-sizing": ("Millions of small files slow listing and reads.", "High-frequency micro-batches without compaction.", "Avg file size < 32 MB in table stats.", "Scheduled compaction; target 128–256 MB."),
    "compaction": ("Metadata and read amplification from file fragmentation.", "Append-only writes without rewrite.", "Read planning time grows; open file count high.", "Iceberg/Delta rewrite_data_files on schedule."),
}


def main() -> None:
    print("Generating portfolio content...")

    # Root README
    write("README.md", f"""# Sharath Chandra — Principal Data Engineering Portfolio

Production-grade open-source portfolio positioning **{AUTHOR}** as a Principal Data Engineer.

## Flagship Repositories

| Repository | Purpose |
|------------|---------|
| [autonomous-data-platform](./autonomous-data-platform/) | Intelligent, self-healing data platform |
| [data-platform-reference-architecture](./data-platform-reference-architecture/) | CTO-grade architecture handbook |
| [principal-data-engineering-playbook](./principal-data-engineering-playbook/) | Principal-level knowledge base |
| [metadata-copilot](./metadata-copilot/) | AI assistant for metadata & lineage |
| [iceberg-health-monitor](./iceberg-health-monitor/) | Iceberg table health utility |
| [spark-performance-playbook](./spark-performance-playbook/) | Deep Spark optimization guide |

## GitHub Profile

Copy [profile/README.md](./profile/README.md) to `github.com/<username>/<username>` for your profile README.

## Publishing to GitHub

Each subdirectory is designed as an **independent repository**. To publish:

```bash
cd autonomous-data-platform
git init && git add . && git commit -m "Initial commit"
gh repo create autonomous-data-platform --public --source=. --push
```

Repeat for each flagship repo. Pin all six on your GitHub profile.

## Author

**{AUTHOR}** — {TITLE} · 11+ years · Spark · Kafka · Iceberg · AWS
""")

    # Profile README
    write("profile/README.md", f"""<div align="center">

# Sharath Chandra

### Principal Data Engineer · Platform Architecture · Lakehouse · Streaming

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-blue)](https://linkedin.com/in/sharathchandra)
[![Email](https://img.shields.io/badge/Email-Contact-red)](mailto:sharath@example.com)

*Building autonomous data platforms that scale with the business—not against it.*

</div>

---

## Professional Summary

Principal Data Engineer with **11+ years** designing and operating petabyte-scale data platforms. I've built **60+ Spark pipelines**, led enterprise lakehouse migrations, and consistently delivered **60% ETL runtime reduction**, **10–20× query improvements**, and **$50K+ annual cloud savings**—while mentoring engineers and owning architecture for systems spanning Salesforce, clickstream, Amazon Connect, and analytics platforms.

## Technical Expertise

| Domain | Technologies |
|--------|--------------|
| **Processing** | Apache Spark, Kafka, Flink, Airflow |
| **Storage** | Iceberg, Delta Lake, Redshift, S3 |
| **Infrastructure** | AWS (EMR, Glue), Kubernetes, Terraform |
| **Governance** | OpenMetadata, data contracts, lineage |
| **AI for Data** | Metadata copilots, NL-to-SQL, RCA automation |

## Architecture Expertise

- Lakehouse & medallion architectures at enterprise scale
- Real-time analytics & CDC pipelines
- Data mesh with federated governance
- Customer 360 & dimensional modeling
- FinOps-aware platform design

## Platform Engineering Expertise

- Golden paths & self-service data products
- Observability: freshness, volume, schema, lineage
- Cost attribution & capacity planning
- Architecture reviews & technical strategy

## Impact Metrics

| Metric | Result |
|--------|--------|
| Pipelines operated | **60+** production Spark jobs |
| ETL runtime | **−60%** via optimization & redesign |
| Query performance | **10–20×** on critical marts |
| Cloud cost | **$50K+/year** savings |
| Leadership | Architecture reviews · Mentorship |

## Flagship Repositories

| Repo | Description |
|------|-------------|
| [**autonomous-data-platform**](https://github.com/sharathchandra/autonomous-data-platform) | Self-monitoring platform with drift detection, RCA, and AI copilot |
| [**data-platform-reference-architecture**](https://github.com/sharathchandra/data-platform-reference-architecture) | Principal-level architecture handbook |
| [**principal-data-engineering-playbook**](https://github.com/sharathchandra/principal-data-engineering-playbook) | Book-chapter deep dives on data engineering |
| [**metadata-copilot**](https://github.com/sharathchandra/metadata-copilot) | LLM-powered metadata assistant |
| [**iceberg-health-monitor**](https://github.com/sharathchandra/iceberg-health-monitor) | Iceberg health scores & optimization |
| [**spark-performance-playbook**](https://github.com/sharathchandra/spark-performance-playbook) | Production Spark tuning playbook |

## Technology Stack

`Python` `SQL` `Spark` `Kafka` `Iceberg` `Delta` `AWS` `Airflow` `K8s` `dbt` `OpenMetadata` `Redshift` `EMR`

## Engineering Principles

1. **Platforms fail visibly** — silent data corruption is worse than a failed job.
2. **Ownership is architectural** — every table has an on-call, not just a creator.
3. **Optimize economics, not demos** — p99 under load beats lab benchmarks.
4. **Document decisions, not just code** — ADRs outlive repositories.
5. **Teach the system** — principals multiply through others.

## Current Focus

- Autonomous data platform patterns (drift, RCA, cost)
- GenAI for metadata discovery & NL-to-SQL
- Iceberg operational excellence at scale

## Architecture Gallery

```mermaid
flowchart LR
    A[Sources] --> B[Kafka]
    B --> C[Spark]
    C --> D[Iceberg]
    D --> E[Metadata]
    E --> F[AI Copilot]
    D --> G[Observability]
```

## Contact

Open an issue on any flagship repo or connect on LinkedIn for architecture discussions.
""")

    # Reference architectures
    for slug, (title, problem, tech) in ARCHITECTURES.items():
        write(f"data-platform-reference-architecture/architectures/{slug}/README.md", arch_doc(slug, title, problem, tech))

    write("data-platform-reference-architecture/README.md", """# Data Platform Reference Architecture

> The architecture handbook a Principal Data Engineer presents to a CTO.

## Architectures

| Architecture | Description |
|--------------|-------------|
| [Customer 360](./architectures/customer360/) | Unified customer entity across channels |
| [Lakehouse](./architectures/lakehouse/) | ACID open-format analytics platform |
| [Streaming](./architectures/streaming/) | Event-driven real-time processing |
| [CDC](./architectures/cdc/) | Change capture with schema evolution |
| [Data Mesh](./architectures/data-mesh/) | Federated domain ownership |
| [ML Platform](./architectures/ml-platform/) | Features, training, governed promotion |
| [Feature Store](./architectures/feature-store/) | Offline/online feature serving |
| [Real-Time Analytics](./architectures/real-time-analytics/) | Sub-minute dashboards & APIs |
| [Governance](./architectures/governance/) | Policy, classification, audit |
| [Observability](./architectures/observability/) | Freshness, volume, schema, lineage |
| [FinOps](./architectures/finops/) | Cost attribution & optimization |
| [Security](./architectures/security/) | Zero-trust data access |

## How to Use

Each architecture is self-contained with problem statement, diagrams, tradeoffs, failure modes, and interview notes.

## Contributing

Propose new architectures via RFC in `adr/`.
""")

    # Playbook chapters
    for section, topics in PLAYBOOK.items():
        for topic, (summary, points) in topics.items():
            write(
                f"principal-data-engineering-playbook/{section}/{topic}/README.md",
                playbook_chapter(section, topic, summary, points),
            )

    write("principal-data-engineering-playbook/README.md", """# Principal Data Engineering Playbook

> Public knowledge base written at **book-chapter depth** for Principal Data Engineers.

## Sections

- **Data Modeling** — Star/snowflake schema, SCD, Data Vault, Customer 360
- **Distributed Systems** — CAP, consistency, consensus, events
- **Spark Internals** — Catalyst, Tungsten, AQE, skew, partitioning
- **Kafka** — EOS, consumer groups, offsets, DLQ, event design
- **Lakehouse** — Iceberg, Delta, Hudi, metadata layers
- **Data Quality** — Freshness, completeness, accuracy, reconciliation
- **Observability** — Monitoring, logging, metrics, lineage
- **FinOps** — Cost optimization, capacity, attribution
- **Platform Engineering** — Golden paths, DX, self-service
- **Principal Engineering** — Reviews, strategy, roadmaps, ADRs, leadership

Browse each topic folder for standalone chapters.
""")

    # Spark playbook
    for slug, (problem, root, detect, opt) in SPARK_TOPICS.items():
        write(f"spark-performance-playbook/topics/{slug}/README.md", spark_topic(slug, problem, root, detect, opt))

    write("spark-performance-playbook/README.md", """# Spark Performance Playbook

> Deep Spark expertise: problem → root cause → detection → optimization → benchmarks.

## Topics

| Topic | Focus |
|-------|-------|
| [Broadcast Joins](./topics/broadcast-joins/) | Eliminate shuffle on star joins |
| [Skew Handling](./topics/skew-handling/) | Straggler task mitigation |
| [AQE](./topics/aqe/) | Runtime-adaptive plans |
| [Bucketing](./topics/bucketing/) | Colocate join keys |
| [Partitioning](./topics/partitioning/) | Pruning vs small files |
| [Caching](./topics/caching/) | Iterative workload reuse |
| [Shuffle Optimization](./topics/shuffle-optimization/) | Reduce spill & bytes |
| [Memory Tuning](./topics/memory-tuning/) | Heap & off-heap balance |
| [Executor Tuning](./topics/executor-tuning/) | Cluster right-sizing |
| [File Sizing](./topics/file-sizing/) | Target file layout |
| [Compaction](./topics/compaction/) | Rewrite fragmented tables |

Each topic includes production guidance and `examples/`.
""")

    print("Done.")


if __name__ == "__main__":
    main()
