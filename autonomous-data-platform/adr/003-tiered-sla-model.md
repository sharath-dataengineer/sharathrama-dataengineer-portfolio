# ADR-003: Tiered SLA Model for Freshness

## Status

Accepted

## Context

Not all tables have the same freshness requirement. A revenue fact feeding executive dashboards has a hard SLA; a raw-layer table used for exploratory analysis does not. Treating every table identically means either over-alerting on low-priority tables or under-protecting high-priority ones. A single threshold produces both false positives (noise) and false negatives (missed SLA breaches on critical tables).

## Decision

Define four freshness SLA tiers — Platinum, Gold, Silver, Bronze — assigned per table in the catalog at registration time. Each tier carries a defined expected refresh cadence, a lateness tolerance window, and an escalation path:

| Tier | Expected cadence | Tolerance | Escalation |
|------|-----------------|-----------|------------|
| Platinum | Hourly | 15 min | PagerDuty P1 → on-call |
| Gold | Daily | 2 hours | Slack P2 → team channel |
| Silver | Daily | 8 hours | Slack P3 → data-alerts |
| Bronze | Weekly / ad hoc | None | Log only |

The freshness monitor reads the tier from catalog metadata and applies tier-specific thresholds when evaluating staleness.

## Consequences

**Positive:** Alert fatigue drops significantly — Bronze and Silver tables don't page on-call. Platinum tables get aggressive monitoring without raising the noise floor. Teams can register new tables and self-assign a tier.

**Negative:** Tiers must be kept current as table criticality changes. A table promoted from Silver to Platinum without updating catalog metadata will be under-monitored until the metadata is corrected.

## Alternatives Considered

- **Single global threshold** — Simple to implement, but produces high false-positive rate and misses nuanced criticality differences.
- **Per-table thresholds** — Maximum flexibility, but operationally expensive; 60+ tables means 60+ threshold configurations to maintain.
- **SLA declared in pipeline config** — Couples monitoring policy to pipeline code; policy changes require pipeline redeployment.
