# Data Platform Reference Architecture

> The architecture handbook a Data Engineer presents to a CTO.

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

## Grounded in Production

These are not whiteboard patterns. They are distilled from 12+ years designing and operating data platforms at scale — most recently at a large US financial-software company serving multiple business domains (CRM, clickstream behavioral data, contact-center event streams, and billing/analytics).

The patterns here reflect decisions made under real constraints:

- **Customer 360 / CDC / Streaming** — built from unifying CRM, clickstream, and contact-center sources into a governed lakehouse, with exactly-once ingestion and sub-hour freshness for activation.
- **Lakehouse / FinOps** — informed by a **~60% ETL runtime reduction** and **$50K+/year** cloud cost reduction delivered through medallion redesign, Iceberg compaction economics, and EMR right-sizing.
- **Observability / Governance** — shaped by operating **100+ production Spark pipelines** where freshness, lineage, and ownership had to be answerable during incidents, not reconstructed after them.

Where a pattern cites specific numbers, they are representative of production workloads at this scale, generalized to protect confidentiality.

## Contributing

Propose new architectures via RFC in `adr/`.
