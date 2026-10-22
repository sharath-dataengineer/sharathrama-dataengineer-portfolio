# Autonomous Data Platform

[![Architecture](https://img.shields.io/badge/docs-architecture-blue)](./architecture.md)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache%202.0-green.svg)](./LICENSE)

## What This Is

The pipeline monitoring core — SparkListener event capture → LightGBM risk scoring → Claude-powered root cause advisory — is a production system I built and operated at a large US financial-software company. That system is documented as a full case study in [`pipeline-health-monitor`](../pipeline-health-monitor/).

This repository extends those production patterns into a reference architecture for a fully autonomous data platform: what happens when you apply the same proactive-intelligence approach across schema drift, cost attribution, lineage, and governance simultaneously. The monitoring components here are derived from that production work. The broader integrated platform represents the architecture I would design given the mandate and a greenfield.

---

## The Problem This Architecture Solves

Modern data platforms suffer from:

- Broken pipelines discovered by executives, not monitors
- Schema drift breaking downstream marts silently
- Ownership confusion during incidents
- Runaway cloud costs on stale jobs
- Missing lineage when impact analysis matters most
- RCA documents written after every Sev-2

## The Vision

The **Autonomous Data Platform** continuously observes the data estate and acts as a platform nervous system:

| Capability | Description |
|------------|-------------|
| Pipeline monitoring | SLO tracking, anomaly detection, predictive failure signals |
| Schema drift detection | Contract tests + statistical column profiling |
| Freshness & volume | Tiered SLAs with automatic escalation |
| Data quality | Great Expectations-style checks orchestrated centrally |
| RCA generation | Correlates logs, lineage, deploys, and schema changes |
| Cost monitoring | Per-domain attribution with optimization recommendations |
| AI copilot | Natural language queries over metadata and incidents |
| Governance | Policy enforcement, ownership validation, audit trails |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        SF[Salesforce]
        CS[Clickstream]
        AC[Amazon Connect]
        API[SaaS APIs]
    end
    subgraph Ingestion
        K[Kafka]
    end
    subgraph Processing
        SP[Spark on EMR/K8s]
    end
    subgraph Storage
        IC[Iceberg Lakehouse]
    end
    subgraph Metadata
        OM[OpenMetadata]
        LIN[Lineage Service]
    end
    subgraph Monitoring
        FM[Freshness Monitor]
        CM[Cost Monitor]
        SD[Schema Drift Detector]
        DQ[Quality Gates]
    end
    subgraph Intelligence
        RCA[RCA Generator]
        AI[AI Assistant]
        AL[Alerting Service]
    end
    subgraph Governance
        GOV[Governance Layer]
    end
    SF --> K
    CS --> K
    AC --> K
    API --> K
    K --> SP --> IC
    SP --> OM
    IC --> OM
    OM --> LIN
    IC --> FM
    SP --> CM
    OM --> SD
    IC --> DQ
    FM --> RCA
    SD --> RCA
    DQ --> RCA
    LIN --> AI
    OM --> AI
    RCA --> AL
    AI --> AL
    GOV --> SP
    GOV --> IC
```

## Components

| Service | Responsibility |
|---------|----------------|
| **Metadata Service** | Catalog sync, ownership graph, table contracts |
| **Lineage Service** | Column-level lineage via OpenLineage |
| **Freshness Monitor** | SLA timers, watermark tracking, tiered alerts |
| **Cost Monitor** | Job-level $ attribution, anomaly detection |
| **Schema Drift Detector** | Profiling + contract diff against registry |
| **RCA Generator** | Incident correlation engine |
| **AI Assistant** | NL queries, fix recommendations, SQL generation |
| **Alerting Service** | PagerDuty/Slack routing with context bundles |
| **Governance Layer** | PII tags, access policies, approval workflows |

## Repository Layout

```
autonomous-data-platform/
├── README.md
├── architecture.md
├── tradeoffs.md
├── design-decisions.md
├── future-roadmap.md
├── src/autonomous_platform/
│   ├── monitors/          # Freshness, cost, drift detectors
│   └── services/          # Metadata, lineage, RCA, alerting
├── infra/                 # Docker Compose, K8s manifests
├── docs/                  # Operational guides
├── adr/                   # Architecture decision records
└── examples/              # Integration examples
```

## Documentation

- [Architecture](./architecture.md) — System design deep dive
- [Tradeoffs](./tradeoffs.md) — Key engineering decisions
- [Design Decisions](./design-decisions.md) — ADR index
- [Future Roadmap](./future-roadmap.md) — Platform evolution
- [ADR-001: Event-Driven Monitoring](./adr/001-event-driven-monitoring.md)

## Author

**Sharath Rama** — Staff Data Engineer · 12+ years building production data platforms
