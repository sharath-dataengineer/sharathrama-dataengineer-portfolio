# Design Decisions

Architecture Decision Records (ADRs) capture **context**, not just outcomes.

## Index

| ADR | Title | Status |
|-----|-------|--------|
| [001](./adr/001-event-driven-monitoring.md) | Event-driven pipeline monitoring | Accepted |
| [002](./adr/002-openmetadata-as-control-plane.md) | OpenMetadata as control plane | Accepted |
| [003](./adr/003-tiered-sla-model.md) | Tiered SLA model for freshness | Accepted |
| [004](./adr/004-rca-as-async-job.md) | RCA generation as async job | Accepted |
| [005](./adr/005-copilot-human-in-the-loop.md) | Human-in-the-loop for copilot actions | Accepted |

## Decision Process

1. **RFC** — Problem, constraints, options (1 page)
2. **Review** — Platform + domain stakeholders
3. **ADR** — Record decision; link from services
4. **Revisit trigger** — Scale 10×, Sev-1 incident, or cost threshold

## Template

See `adr/template.md` for new ADRs.
