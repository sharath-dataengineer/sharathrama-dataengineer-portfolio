# ADR-001: Event-Driven Pipeline Monitoring

## Status

Accepted

## Context

Polling Airflow/Spark APIs every N minutes adds latency and misses fast failures. Pipeline lifecycle events (start, success, fail) are already emitted by orchestrators.

## Decision

Monitors subscribe to `pipeline.lifecycle` events on Kafka. Supplement with scheduled table scans for staleness without recent job activity.

## Consequences

**Positive:** Sub-minute detection; decoupled monitor scaling.

**Negative:** Requires event instrumentation on all orchestrators; event bus becomes critical dependency.

## Alternatives Considered

- **Poll-only** — Simpler, too slow for gold-tier SLAs.
- **Push from Airflow callbacks** — Per-DAG wiring; doesn't scale to 60+ pipelines.
