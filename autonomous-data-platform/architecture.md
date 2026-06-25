# Autonomous Data Platform — Architecture

## Overview

The platform implements a **observe → correlate → recommend → (optionally) remediate** loop across the entire data estate. It is not a replacement for Spark, Kafka, or Iceberg—it is the operational intelligence layer that makes those systems survivable at scale.

## Design Tenets

1. **Metadata is the control plane** — Every monitor, alert, and copilot query resolves through the metadata graph.
2. **Events, not polls** — Pipeline state changes emit domain events; monitors react instead of scraping.
3. **Tiered autonomy** — Recommend by default; auto-remediate only for well-understood, reversible actions.
4. **Ownership is data** — Tables without owners cannot deploy to production.

## Layered Architecture

```mermaid
flowchart TB
    subgraph L1[Data Plane]
        ING[Ingestion]
        PROC[Processing]
        STORE[Iceberg Storage]
    end
    subgraph L2[Metadata Plane]
        CAT[Catalog]
        LIN[Lineage]
        OWN[Ownership Registry]
    end
    subgraph L3[Observability Plane]
        MET[Metrics]
        LOG[Structured Logs]
        TRA[Traces / OpenLineage]
    end
    subgraph L4[Intelligence Plane]
        ANO[Anomaly Detection]
        RCA[RCA Engine]
        COP[AI Copilot]
    end
    subgraph L5[Governance Plane]
        POL[Policies]
        AUD[Audit]
    end
    L1 --> L2
    L1 --> L3
    L2 --> L4
    L3 --> L4
    L4 --> L5
```

## Sequence: Freshness Failure → RCA → Alert

```mermaid
sequenceDiagram
    participant Airflow
    participant Spark
    participant Iceberg
    participant Freshness as Freshness Monitor
    participant Lineage
    participant RCA
    participant Slack

    Airflow->>Spark: Trigger daily_mart job
    Spark->>Iceberg: Write gold.customer_revenue
    Note over Iceberg: Partition 2024-01-15 missing
    Freshness->>Iceberg: Check watermark
    Freshness-->>Freshness: SLA breach detected
    Freshness->>Lineage: Get upstream deps
    Lineage-->>RCA: bronze.orders stale 6h
    RCA->>RCA: Correlate with schema deploy
    RCA->>Slack: Context bundle + owner @data-orders
```

## Service Specifications

### Metadata Service

- Syncs OpenMetadata entities every 5 minutes
- Validates ownership tags on deploy
- Exposes REST API for copilot retrieval

### Freshness Monitor

- Watermark-based SLAs per table tier (gold/silver/bronze)
- Supports partition-level granularity
- Emits `freshness.breach` events

### Schema Drift Detector

- Compares live profiling vs registered contracts
- Detects: added columns, type widening, null rate shifts
- Blocks downstream deploys on breaking changes (configurable)

### RCA Generator

Input signals:
- Pipeline logs (structured JSON)
- Lineage graph (upstream/downstream)
- Recent deploys (Git + Airflow metadata)
- Schema registry diffs

Output: Markdown RCA draft with timeline, blast radius, suggested fixes.

### AI Copilot

- Retrieval-augmented over metadata + runbooks
- Tools: lineage lookup, SQL generation, ownership query
- Does **not** execute mutations without human approval

## Deployment Topology

| Environment | Compute | Metadata | Monitors |
|-------------|---------|----------|----------|
| Dev | Docker Compose | Local OpenMetadata | Single-process |
| Staging | EKS namespace | Shared OM instance | Horizontally scaled |
| Prod | EKS + EMR | HA OpenMetadata | Sharded by domain |

## Security

- Service-to-service mTLS inside cluster
- Copilot queries scoped by user's data domain
- Audit log for every autonomous action recommendation

## Scaling

- Monitors are stateless; shard by `domain` label
- RCA engine uses async job queue (SQS/Kafka)
- Metadata cache (Redis) for hot lineage paths
