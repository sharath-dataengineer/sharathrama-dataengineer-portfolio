# Data Governance Plane

> Policy-as-code, classification, lineage, and access control enforced *at the engine* across a multi-engine lakehouse — not bolted on as quarterly audit theater.

## Problem Statement

Governance fails when it lives in a wiki. By the time a Confluence page says a column is PII, three Spark jobs have already copied it into a feature table, an analyst has exported it to a CSV, and a fine-tuning job has embedded it into a model. The control point has to sit *between the query and the bytes*, evaluated on every read, by every engine, with a decision that is logged.

The concrete problem this pattern solves: a single physical copy of data in Iceberg/Delta on S3 is queried by Spark, Trino, Databricks SQL, and Flink. Each engine has its own auth model. Sensitive columns (SSN, EIN, bank routing, tax AGI) must be masked or denied based on *who is asking and why*, classification must be discovered automatically (humans will not tag 40,000 columns), and every access decision plus every schema change must produce an immutable audit record that a SOX or SOC 2 auditor can query. None of this can add more than single-digit milliseconds to query planning, and it cannot require copying data into per-tenant silos.

This is the **control plane** for the lakehouse. It does not move data. It decides who sees what, proves it after the fact, and tells you where any column came from.

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Policy enforcement | Authorization decision per table/column/row, multi-engine | p99 < 8 ms added to query planning |
| Coverage | Engines governed by one policy model | Spark, Trino, Databricks SQL, Flink — no engine bypass |
| Classification | Automated PII/sensitive-data discovery on new columns | ≥ 95% recall on known tags within 1h of table creation |
| Lineage | Column-level lineage capture | ≥ 90% of production tables, refreshed within 15 min of job completion |
| Audit | Immutable access + admin event log | 100% of grant/deny decisions, 7-year retention, tamper-evident |
| Catalog freshness | Schema/owner/tag sync from sources | < 15 min staleness for active tables |
| Availability | Policy Decision Point uptime | 99.95% — a PDP outage cannot become a data outage |
| Scale | Governed assets / concurrent policy evals | 50K+ tables, 2M+ columns, 10K+ concurrent queries |
| Latency budget | Classification scan impact on source | Read-only sampling, < 5% of table scanned per profile |

The hard non-functional requirement is the 99.95% PDP availability coupled with the latency budget: governance must be **fail-safe but not fail-closed-into-an-outage**. A misconfigured or unreachable policy engine that blocks every query is worse than the risk it mitigates. The architecture below pushes a cached decision to the engine so a PDP blip degrades to last-known-good policy, not a global 403.

## Architecture Diagram

```mermaid
flowchart TB
    subgraph Sources["Metadata & Event Sources"]
        GLUE[Glue / Hive Metastore]
        ICE[Iceberg Catalog REST]
        QLOG[Engine query logs<br/>Spark/Trino/Flink]
        DDL[Schema-change events]
    end

    subgraph Ingest["Metadata Ingestion"]
        OMI[OpenMetadata<br/>ingestion connectors]
        CLASS[Classifier<br/>regex + ML column profiler]
        LIN[Lineage parser<br/>SQL AST + Spark listener]
    end

    subgraph Catalog["Governance Control Plane"]
        CAT[(Catalog + Glossary<br/>tags, owners, contracts)]
        PAP[Policy Admin Point<br/>policy-as-code repo]
        PDP[Policy Decision Point<br/>OPA / Ranger eval]
        AUDIT[(Audit log<br/>append-only, WORM)]
    end

    subgraph Enforce["Policy Enforcement Points (per engine)"]
        TRINO[Trino access-control SPI]
        SPARKPE[Spark plugin /<br/>Databricks UC]
        FLINKPE[Flink catalog hook]
    end

    subgraph Data["Single Physical Copy"]
        S3[(Iceberg tables on S3<br/>bronze/silver/gold)]
    end

    GLUE --> OMI
    ICE --> OMI
    DDL --> OMI
    QLOG --> LIN
    OMI --> CAT
    OMI --> CLASS
    CLASS -->|tags| CAT
    LIN -->|column lineage| CAT
    CAT -->|tag-based policy inputs| PDP
    PAP -->|compiled policy bundles| PDP
    PDP -.cached decisions.-> TRINO
    PDP -.cached decisions.-> SPARKPE
    PDP -.cached decisions.-> FLINKPE
    TRINO --> S3
    SPARKPE --> S3
    FLINKPE --> S3
    TRINO -->|decision events| AUDIT
    SPARKPE -->|decision events| AUDIT
    FLINKPE -->|decision events| AUDIT
```

The shape that matters: metadata flows *up* into the catalog, policy flows *down* into the engines, and the data plane (S3) is touched only by the engines themselves. The control plane never sits in the hot path of bytes — only in the hot path of the *decision*, and that decision is cached at the enforcement point.

## Data Flow

There are two flows that interleave: the **metadata/policy flow** (eventually consistent, minutes) and the **enforcement flow** (synchronous, milliseconds).

1. **Discover** — OpenMetadata ingestion connectors poll the Glue/Iceberg REST catalogs and consume DDL events. New table `silver.payments.transactions` appears with 38 columns.
2. **Classify** — The column profiler samples ≤5% of rows. A regex/Luhn check flags `card_pan`, an ML profiler flags `email`, `ein`, `routing_no`. These become `PII.high` / `PII.medium` tags on the columns in the catalog. Owners get a notification to confirm or override.
3. **Link lineage** — The Spark `QueryExecutionListener` and Trino query-log parser emit column-level lineage: `gold.fraud.features.pan_hash` derives from `silver.payments.transactions.card_pan`. The catalog now knows the tag *propagates* downstream even though the hash column was never directly profiled.
4. **Author policy** — Engineers write policy-as-code in the Policy Admin Point repo (Rego or Ranger policy JSON), e.g. *"`PII.high` columns are masked to NULL unless the principal is in `fraud-analysts` AND the query carries an approved purpose tag."* CI validates and compiles to a signed bundle.
5. **Distribute** — The Policy Decision Point loads the bundle and the current tag graph from the catalog. Enforcement points (Trino SPI, Spark plugin / Unity Catalog, Flink hook) pull and cache the relevant policy slice on a 30–60s TTL.
6. **Enforce** — Analyst runs `SELECT card_pan FROM silver.payments.transactions`. The engine's enforcement point evaluates the cached decision against the user's groups and purpose tag, rewrites the plan to mask `card_pan → NULL`, and runs the query. No round trip to the PDP on the hot path.
7. **Audit** — The enforcement point emits a decision event (`principal`, `table`, `columns`, `decision=MASK`, `policy_id`, `timestamp`) to the append-only audit log. This is the record an auditor queries, and the record that feeds anomaly detection (e.g. an analyst suddenly reading 200 tables they never touched).

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Metadata ingestion | Pull schemas, owners, freshness from catalogs and DDL events | Platform | OpenMetadata connectors, Iceberg REST catalog events |
| Classifier | Auto-tag columns as PII/sensitive via regex + column profiling | Platform | OpenMetadata auto-classification, custom Luhn/regex + lightweight ML profiler |
| Lineage parser | Build column-level lineage from SQL ASTs and Spark listeners | Platform | Spark `QueryExecutionListener`, sqlglot/ANTLR SQL parsing, OpenLineage |
| Catalog + glossary | System of record for tags, owners, data contracts, business glossary | Platform + domain stewards | OpenMetadata |
| Policy Admin Point (PAP) | Where policy-as-code is written, reviewed, versioned, compiled | Platform + security | Git repo, OPA Rego or Apache Ranger policies, CI gates |
| Policy Decision Point (PDP) | Evaluate policy against principal + resource tags | Platform / security | OPA, or Ranger admin + plugin model |
| Policy Enforcement Points (PEP) | Per-engine: rewrite plans to mask/filter/deny | Platform (per-engine integration) | Trino access-control SPI, Spark/Unity Catalog, Flink catalog hook |
| Audit log | Immutable, queryable record of every decision and admin change | Platform / security | Iceberg WORM table or CloudTrail Lake / object-lock S3 |

## Technology Choices

**Catalog + classification: OpenMetadata.** Chosen over DataHub and AWS Glue Data Catalog because it ships first-class column-level tags, auto-classification, a business glossary, and a usable lineage UI in one deployable, with an API that the PDP can query for tag inputs. DataHub is strong on lineage and scale but its policy/classification story leans on external systems; for a small platform team OpenMetadata's batteries-included classification wins. Glue Data Catalog alone is a metastore, not a governance plane — it has no glossary, no auto-classification, and Lake Formation's enforcement only reaches AWS-native engines.

**Enforcement: per-engine PEP, tag-driven, not data-copy.** The rejected alternative is the *vault/tokenization* pattern — copy sensitive columns into a separate masked dataset and grant on the copy. That doubles storage, creates a reconciliation problem, and breaks the moment a new engine reads the raw table. We enforce on the single physical copy via each engine's native access-control hook.

**Policy engine: OPA for non-AWS-native engines, Ranger where the Hadoop/Trino plugin ecosystem already exists; Unity Catalog where the platform is Databricks-first.** OPA/Rego gives policy-as-code that is testable in CI and engine-agnostic. The downside — every engine needs an OPA-aware PEP — is the price of multi-engine governance. We rejected building policy logic inside each engine's config (Trino file-based rules, Spark ACLs) because it fragments the policy across N systems with no single source of truth and no way to prove consistency to an auditor.

**Audit store: Iceberg table with S3 Object Lock (compliance mode).** Rejected a relational DB (does not scale to billions of decision events and is mutable) and plain CloudTrail (covers AWS API calls, not in-query column masking decisions). Object-lock gives tamper-evidence; Iceberg gives queryable, partitioned, 7-year-retainable audit.

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Enforce on single physical copy (no masked duplicates) | One copy of truth, no reconciliation, new engines inherit policy | Every engine needs a maintained PEP integration; an engine without one is a bypass risk |
| Tag-based policy (ABAC) over per-table grants (RBAC) | Policy scales with data — tag once, governed forever via lineage | Wrong/missing tag = silent exposure; classification quality is now a security control |
| Cached decisions at the PEP | PDP outage degrades to last-known-good, not global 403; sub-ms hot path | Policy changes take up to the TTL (30–60s) to propagate; revocation is not instant |
| Auto-classification first, human override second | Covers 40K columns no human will tag; consistent | False negatives are dangerous (un-tagged PII reads clean); requires owner attestation loop |
| Append-only Iceberg audit with object-lock | Tamper-evident, cheap, queryable, auditor-friendly | Cannot delete on a GDPR erasure request — audit log holds principal IDs, needs a separate pseudonymization design |

## Failure Modes

- **PDP unreachable.** *Signal:* PEP cache-miss rate spikes, PDP health check fails. *Mitigation:* PEPs serve last-known-good cached policy with a bounded staleness alarm; a 5-minute stale policy is acceptable, a hard-fail-closed is not. Page only if staleness exceeds the configured ceiling (default 10 min).
- **Un-classified PII column.** *Signal:* a column with a name/pattern matching a sensitive profile (e.g. `*_ssn`, 9-digit numeric, Luhn-valid) appears with no `PII.*` tag for > 1h. *Mitigation:* a daily "untagged-but-suspicious" reconciliation job opens a steward ticket and applies a *deny-by-default* tag until a human classifies it. New data sources are quarantined (default-deny) until classified, not default-open.
- **Lineage gap.** *Signal:* downstream `gold` table has a parent column tagged `PII.high` but the derived column has no inherited tag — caught by a graph-consistency check in the catalog. *Mitigation:* lineage-driven tag propagation runs as a scheduled job; gaps over a threshold block the table from being marked "certified."
- **Policy bundle bad deploy.** *Signal:* CI policy unit tests pass but production deny rate jumps 10x post-deploy. *Mitigation:* canary the bundle to one engine/one tenant, compare decision deltas against the prior bundle on a replay set, auto-rollback on anomaly. Every bundle is versioned and signed; rollback is `git revert` + redistribute.
- **Audit log write back-pressure.** *Signal:* PEP audit-emit queue depth grows, indicating the audit sink can't keep up. *Mitigation:* audit emission is async with a durable local buffer; if the buffer fills, the engine *blocks the query* rather than dropping the record — an un-audited access is a compliance failure, so here we *do* fail closed. This is the one place fail-closed is correct.

## Scaling Strategy

- **Horizontal (decisions):** the PDP is stateless — scale replicas behind a load balancer. Because PEPs cache, PDP QPS is a function of cache TTL and policy-change rate, not query rate. At 10K concurrent queries the PDP sees hundreds of QPS, not tens of thousands.
- **Horizontal (classification):** profiling is embarrassingly parallel per table. Partition the scan queue by source; cap concurrent profiles per source to honor the < 5% scan budget. Backfill classification of a 50K-table estate runs as a bounded-concurrency batch over days, prioritized by table access frequency.
- **Vertical (catalog):** OpenMetadata's metadata DB grows with assets × versions. Right-size the backing store, archive stale entity versions, and shard lineage queries. At 2M columns the lineage graph is the heavy object — keep it in a graph-optimized store, not row-by-row joins.
- **Organizational:** federated computational governance. Central platform owns the PDP, PEPs, classifier, and the *global* policies (e.g. all `PII.high` masking). Domain stewards own their tags, glossary terms, and *local* policies within guardrails. The platform sets the policy *grammar*; domains fill in the *values*. This is what lets governance keep up with hundreds of producers without a central bottleneck — see [data-mesh](../data-mesh/README.md) for the producer-side contract that feeds this.

## Cost Considerations

- **Compute (classification):** the dominant variable cost. Sampling ≤5% and prioritizing by access frequency keeps profiling spend bounded; full re-profiling on every table version is the trap. Re-profile only on schema change or on a slow rotation (e.g. 90 days) for stable tables.
- **Compute (enforcement):** near-zero by design — caching means policy eval adds single-digit ms in-process, no extra cluster. The cost is engineering integration, not runtime.
- **Storage (audit):** billions of decision events at ~200 bytes each is terabytes/year. Partition the Iceberg audit table by day, compact to 256 MB files, and tier to S3 Glacier after the hot query window (e.g. 90 days) while staying within object-lock retention. See [finops](../finops/README.md) for the chargeback model that attributes governance cost back to domains.
- **Storage (no duplication):** the headline saving versus the tokenization/masked-copy alternative — governing the single copy avoids a 2x storage bill on your most sensitive (and often largest) tables.
- **Egress:** none added — the control plane exchanges metadata and decisions, kilobytes, co-located with the engines.

## Operational Considerations

- **SLOs:** PDP availability 99.95%; policy-propagation latency < 60s p99; classification recall ≥ 95% on the labeled test set (run weekly against a held-out set of known-tagged columns); audit completeness 100% (any gap is a sev2).
- **On-call:** the governance plane has its own rotation. Pages are tuned to *stale policy beyond ceiling*, *audit write failure*, and *classification recall regression* — not to individual deny events (those are expected and noisy).
- **Runbooks:** (1) PDP outage → confirm PEPs on cached policy, restore PDP, validate cache refresh. (2) Bad policy bundle → identify version, `git revert`, redistribute, verify deny-rate normalizes. (3) New-source onboarding → register connector, run initial profile, steward attestation, lift default-deny quarantine. (4) Auditor request → query audit Iceberg table by principal/resource/time-range, export signed result.
- **Reviews:** quarterly access-pattern review with security — who reads `PII.high`, are purpose tags honest, which grants are stale. Tie classification recall to a tracked metric, not a vibe. Cross-reference the [security](../security/README.md) doc for the IAM/encryption layer this plane sits on top of, and [observability](../observability/README.md) for where decision metrics land.

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| Lake Formation + Glue only | All-AWS, Athena/Redshift/EMR-only estate | No glossary, no auto-classification, enforcement doesn't reach Trino/Flink/external Spark |
| Tokenization / masked-copy datasets | Hard regulatory mandate for physical separation; very few sensitive columns | 2x storage, reconciliation drift, breaks on every new engine and new query pattern |
| Per-engine native ACLs (Trino file rules + Spark ACLs + DB grants) | Single-engine shop, small table count | Policy fragments across N systems, no single source of truth, impossible to prove consistency to an auditor |
| Manual stewardship in a spreadsheet/wiki | < 100 tables, low-sensitivity data, early stage | Does not survive 40K columns or an audit; controls live outside the query path so they don't actually enforce |
| Databricks Unity Catalog as the whole plane | Databricks-first, single-vendor lakehouse | Excellent inside Databricks, weaker for genuinely multi-engine (Trino/Flink) governance on one copy |

## Interview Discussion Notes

How a principal frames this for a CTO:

- **Lead with the control point, not the tools.** "Governance only works if it sits between the query and the bytes and is evaluated on every read by every engine. Everything else — catalogs, classifiers, policies — exists to feed that one decision." This reframes governance from a compliance cost into an enforced runtime property.
- **Name the two flows and why they're decoupled.** Metadata/policy is eventually consistent (minutes); enforcement is synchronous (milliseconds) and cached. The decoupling is *why a governance outage can't become a data outage* — the single most important availability argument, and the thing most "governance platform" pitches get wrong by fail-closing.
- **Be explicit about where you fail-closed vs fail-open.** Audit write failure → fail closed (no un-audited access). PDP unreachable → fail open to last-known-good cached policy. Knowing the difference is the senior signal.
- **The honest weak spot:** classification quality is now a security control. If the ML profiler misses a PII column, it reads clean. Mitigations are the default-deny quarantine on new sources, weekly recall measurement, and the lineage-driven tag propagation that catches derived columns. Don't pretend the classifier is perfect — show the safety net.
- **Tie it to dollars and audits:** governing the single physical copy avoids a 2x storage bill on the most sensitive tables, and the append-only audit table turns a multi-week SOC 2 evidence scramble into a single Iceberg query. That's the line a CTO repeats to the board.
- **The org story:** federated computational governance — central platform owns the grammar and the global policies, domains own their tags and local policies. That is what lets governance scale with the number of data producers instead of becoming the team everyone waits on.
