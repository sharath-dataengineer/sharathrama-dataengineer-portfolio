# Tradeoffs

## Build vs Buy

| Area | Decision | Rationale |
|------|----------|-----------|
| Catalog | OpenMetadata (open) | Avoid vendor lock-in; REST API for copilot |
| Quality | Great Expectations + custom orchestration | Mature checks; platform owns scheduling |
| Alerting | Custom router on PagerDuty/Slack APIs | Context bundles are our differentiator |
| AI | LLM API + RAG | No fine-tune initially; metadata is grounding |

## Autonomy Level

| Action | Autonomy | Why |
|--------|----------|-----|
| Detect freshness breach | Full auto | Read-only, low risk |
| Draft RCA | Full auto | Human publishes |
| Pause downstream DAG | Recommend | Blast radius varies |
| Compact Iceberg table | Recommend | Resource-intensive |
| Roll back schema | Manual | Irreversible without review |

## Event-Driven vs Scheduled Polling

**Chose:** Hybrid — events for pipeline lifecycle; scheduled scans for table profiling.

Polling-only doesn't catch sub-hour failures fast enough. Pure event-driven misses tables with no recent writes (stale partition detection).

## Centralized vs Federated Monitors

**Chose:** Federated ownership, centralized platform.

Domain teams define SLAs and contracts. Platform provides monitors, SDKs, and escalation routing. Avoids "platform team becomes bottleneck" while keeping consistent observability.

## Iceberg vs Delta as Primary Store

**Chose:** Iceberg for open multi-engine interoperability.

Delta is excellent in Databricks-native estates. This platform targets AWS EMR + Athena + Spark—Iceberg's REST catalog and hidden partitioning win.
