# ADR-004: RCA Generation as Async Job

## Status

Accepted

## Context

When a pipeline fails, the on-call engineer needs a root cause summary fast — but generating a useful RCA requires correlating multiple signals: CloudWatch logs, lineage graph, recent deploys, upstream data volumes, schema change history. Fetching and correlating these signals synchronously (inside the alert path) would add 15–30 seconds of latency to every alert and introduce failure modes (log API timeout, lineage graph unavailable) that could suppress the alert entirely.

## Decision

RCA generation runs as an **asynchronous job** triggered by the failure event. The initial alert fires immediately with the failure signal and owner context. The RCA engine runs in parallel, and the enriched diagnosis is posted as a follow-up message in the same alert thread within 30–60 seconds. The on-call engineer gets the alert instantly and the explanation shortly after — never blocked by the enrichment step.

The RCA job:
1. Fetches the CloudWatch log tail for the failed job
2. Queries lineage to identify upstream tables and recent changes
3. Looks up the deploy history for the pipeline in the last 48 hours
4. Checks source table volumes for the run window vs the previous run
5. Passes the correlated context to an LLM (Claude via Bedrock) with a structured prompt requesting root-cause hypotheses and recommended actions

## Consequences

**Positive:** Alert latency is not coupled to LLM inference time. RCA enrichment failures (e.g., Bedrock throttle) degrade gracefully — the alert still fires, the enrichment is missing. The async path can be retried independently.

**Negative:** On-call engineer sees two messages instead of one — initial alert, then the RCA follow-up. Requires the alert thread to be structured so the follow-up is clearly associated with the original alert. Async failures need their own monitoring.

## Alternatives Considered

- **Synchronous RCA in alert path** — Simpler sequencing, but alert latency becomes unpredictable and any enrichment failure can suppress the alert.
- **No LLM enrichment** — Removes the async complexity, but on-call engineers spend 10–15 minutes manually correlating signals that the system already has access to.
- **Pre-computed RCA on every run** — Proactively diagnoses every successful run in case it fails later; expensive and mostly wasted (most runs succeed).
