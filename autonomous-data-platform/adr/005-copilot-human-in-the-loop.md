# ADR-005: Human-in-the-Loop for Copilot Actions

## Status

Accepted

## Context

The AI copilot can answer metadata questions, generate SQL, explain lineage, and recommend fixes — all read-only operations. But it also has the capability to take write actions: trigger a pipeline backfill, update table ownership in the catalog, suppress an alert, modify a freshness SLA. Allowing the copilot to execute write actions autonomously creates risk: a misunderstood intent, an incorrectly scoped query, or a hallucinated table name could mutate production state in ways that are hard to reverse.

## Decision

All copilot **read operations** (NL-to-SQL, lineage queries, metadata lookup, health summaries) execute immediately without confirmation.

All copilot **write actions** (pipeline triggers, catalog mutations, alert suppression, SLA changes) require explicit human confirmation before execution. The copilot presents the proposed action with full context — what it will do, which systems are affected, and how to reverse it — and waits for an explicit approval signal before proceeding.

Write actions are also logged with the operator identity, the original natural-language intent, the interpreted action, and the approval timestamp. This creates an auditable trail of every mutation the copilot has facilitated.

## Consequences

**Positive:** Write actions are always authorized by a human. Misinterpreted intents surface before they cause damage. Audit trail satisfies compliance requirements for catalog mutations. Engineers trust the copilot more because they know it cannot act unilaterally on production.

**Negative:** Confirmation adds friction to write workflows — intentionally. For high-frequency write actions (e.g., bulk ownership migrations), the confirmation loop must be batched or it becomes unusable. Determining the boundary between "read" and "write" requires explicit classification of every action the copilot can take.

## Alternatives Considered

- **Fully autonomous writes** — Eliminates confirmation friction but introduces unacceptable risk of unintended mutations on production catalogs and pipelines.
- **No write capability** — Safest option, but significantly limits the copilot's usefulness for operational workflows where the insight and the action live together.
- **Confirmation only for destructive actions** — Partially mitigates risk, but the boundary between "non-destructive" and "destructive" write is hard to define cleanly and erodes over time as capability expands.
