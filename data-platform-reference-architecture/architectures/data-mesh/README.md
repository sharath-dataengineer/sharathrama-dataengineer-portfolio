# Data Mesh

> Decentralized data ownership where domains ship analytics-grade **data products** behind contracts, with a thin platform enforcing **federated computational governance** at publish time.

## Problem Statement

A central data team that owns every pipeline becomes the bottleneck the moment the company crosses ~50 producing engineers. The pattern is always the same: the checkout team changes a column, the central ETL squad finds out three days later when the finance dashboard breaks, and the fix queues behind 40 other tickets. The central team has the SQL skills but not the domain context; the source teams have the context but no incentive to keep downstream consumers alive.

Data mesh inverts the ownership. The team that produces `orders` events also owns the `orders` **data product** — its schema, freshness SLO, quality checks, lineage, and on-call. The platform team stops being a pipeline factory and becomes a paved road: a self-serve substrate (Iceberg tables, a catalog, a contract registry, a policy engine) plus automated governance that runs as a gate, not a committee.

This is an *organizational* pattern with a technical spine. The hard parts are not Spark or Kafka — they are: how does a domain publish a product without a central reviewer; how do you stop 30 domains inventing 30 incompatible `customer_id` definitions; and how do you enforce PII masking globally when no single team owns the data. Those three questions are what "federated computational governance" answers.

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Functional | Self-serve product publishing (no platform-team ticket) | Domain ships a new product version in < 1 day |
| Functional | Discoverable products with machine-readable contracts | 100% of products registered in catalog with schema + SLO |
| Functional | Cross-domain joins without copying data | Single Iceberg copy, queried by Trino/Spark/Athena |
| Functional | Global policy enforcement (PII, retention) at publish | Policy-as-code applied in CI, not post-hoc |
| Non-functional — scale | Domains / data products | 30+ domains, 500+ products, PB-scale total |
| Non-functional — freshness | Per-product SLO, declared in contract | Tiered: gold 15 min, silver 1 h, bronze 24 h |
| Non-functional — interop | Open table format, multi-engine read | Iceberg v2 on S3, REST catalog |
| Non-functional — governance | Column-level lineage + PII classification | Auto-derived, 100% coverage on published products |
| Non-functional — reliability | Per-product availability SLO | 99.9% for gold-tier products |
| Non-functional — cost | Unit cost attributed to owning domain | Per-product $/month chargeback |

## Architecture Diagram

```mermaid
flowchart TB
    subgraph DomA["Orders Domain (self-serve, owns its compute)"]
        AO[(orders OLTP)] -->|Debezium CDC| AK[orders.cdc topic]
        AK --> AT[Spark job<br/>MERGE INTO]
        AT --> APROD[["Data Product: orders_fact<br/>Iceberg · SLO 15m · v3"]]
        ACON[contract.yaml<br/>schema + SLO + SLA]
    end

    subgraph DomB["Customer Domain"]
        BS[(CRM + events)] --> BT[dbt on Trino]
        BT --> BPROD[["Data Product: customer_dim<br/>Iceberg · SLO 1h · v2"]]
        BCON[contract.yaml]
    end

    subgraph Plane["Self-Serve Platform Plane (thin, paved road)"]
        REG[Contract Registry<br/>+ Schema Registry]
        CAT[Catalog / Discovery<br/>DataHub + Iceberg REST]
        POL[Policy Engine<br/>OPA · tags · masking]
        LIN[Lineage + Quality<br/>OpenLineage + GE/SODA]
        OBS[FinOps + Observability]
    end

    ACON -.register.-> REG
    BCON -.register.-> REG
    REG -->|publish gate| POL
    APROD -.metadata.-> CAT
    BPROD -.metadata.-> CAT
    APROD -.run events.-> LIN
    BPROD -.run events.-> LIN
    POL -.enforce.-> APROD
    POL -.enforce.-> BPROD

    subgraph Consumers["Consuming Domains"]
        CJ[Marketing: join orders_fact ⨝ customer_dim]
        ML[ML Platform: feature pipelines]
    end

    CAT --> CJ
    CAT --> ML
    APROD --> CJ
    BPROD --> CJ
    APROD --> ML
```

The key structural difference from a centralized lakehouse: there is no central processing box. Each domain runs its own ingestion and transform compute and publishes an Iceberg-backed **data product**. The platform plane is horizontal and thin — registry, catalog, policy engine, lineage — and it intercepts at the *publish boundary*, not in the data path. Consumers discover products through the catalog and read them in place; they never get a hand-curated extract.

## Data Flow

1. **Domain declares a contract.** The orders team writes `contract.yaml` — Avro/Protobuf schema, semantic types (`order_total` is `monetary_amount_usd`), freshness SLO (15 min), retention (7 years), and PII tags (`email` → `pii.email`). This is committed to the domain repo and pushed to the **Contract Registry** in CI.
2. **Publish-time governance gate.** CI calls the **policy engine** (OPA). It checks: schema is backward-compatible with the registered version, every PII-tagged column has a masking policy, the SLO tier is supported, and `customer_id` matches the global federated definition. A failing check blocks the merge. This is the "computational" in *federated computational governance* — policy runs as code, not as a review meeting.
3. **Domain ingests and transforms on its own compute.** Orders uses Debezium → Kafka Connect → a Spark Structured Streaming job doing `MERGE INTO orders_fact`; Customer uses dbt-on-Trino batch. The platform does not prescribe the engine — only the output format (Iceberg v2) and the contract.
4. **Product is published as an Iceberg table.** The job commits a snapshot. A post-commit hook emits OpenLineage run events and registers/updates the table in the **Iceberg REST catalog** and **DataHub**. The product is now versioned (`orders_fact.v3`) and discoverable.
5. **Quality checks run as SLAs, not suggestions.** Great Expectations / SODA checks declared in the contract run against each new snapshot. A breach (null rate on `order_id` > 0, freshness > 15 min) flips the product's health status in the catalog and pages the *owning* domain's on-call.
6. **Consumers discover and read in place.** The marketing domain finds `orders_fact` and `customer_dim` in the catalog, reads their contracts, and runs a Trino join across both Iceberg tables — no data copied, no central team involved. Policy masking is applied at read time based on the consumer's tags.
7. **Lineage and cost are derived continuously.** OpenLineage builds column-level lineage across the join; FinOps attributes the Trino/S3 cost back to the consuming and producing domains for chargeback.

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Data product | Versioned, contract-backed Iceberg table + its pipeline, SLO, on-call | Producing domain | Iceberg v2, S3, Spark/dbt |
| Contract registry | Source of truth for schemas, SLOs, semantic types, PII tags | Platform (substrate); domains write entries | Confluent Schema Registry + git-backed YAML |
| Policy engine | Publish-time + read-time enforcement of global rules | Platform | OPA / Rego, Lake Formation tags |
| Catalog / discovery | Searchable inventory, ownership, health, contracts | Platform substrate; domains auto-populate | DataHub, Iceberg REST catalog |
| Lineage + quality | Column-level lineage, freshness/quality SLAs | Platform engine; domains author checks | OpenLineage, Great Expectations, SODA |
| Federated governance guild | Cross-domain standards (global `customer_id`, PII taxonomy) | Federated: platform + domain reps | RFCs, encoded as Rego policies |
| FinOps + observability | Per-product cost attribution, SLO dashboards | Platform | Per-tag billing, Grafana |

## Technology Choices

**Iceberg v2 on S3 with a REST catalog** is the spine. A data product is only interoperable if any engine can read it without coordination. Iceberg gives ACID `MERGE INTO`, hidden partitioning, time travel for reproducible consumer reads, and — critically — a single REST catalog that Spark, Trino, Flink, and Athena all bind to. Snapshot isolation means a consumer's long-running Trino query never sees a half-written publish.

**OPA / Rego for policy-as-code.** Federated governance fails when it lives in a wiki. Encoding "every `pii.email` column must reference a masking policy" and "`customer_id` must be the federated 18-char string type" as Rego makes governance a CI gate that runs in every domain's pipeline. The guild proposes rules; the platform ships them as policy bundles; enforcement is automatic and uniform.

**DataHub + OpenLineage for discovery and lineage.** DataHub holds the product inventory, ownership, and health; OpenLineage emits run-level events from each domain's Spark/dbt job so column-level lineage is *derived* rather than hand-drawn. This is what makes a mesh navigable at 500 products.

**Debezium + Kafka Connect for CDC**, where a domain's source is an OLTP DB — log-based capture into a `*.cdc` topic, then `MERGE INTO` the product. See the [CDC architecture](../cdc/README.md) for the capture details this leans on.

**What I rejected:**

- **A central warehouse owning all transforms (Snowflake-only).** It scales technically to PB but not organizationally — it recreates the bottleneck the mesh exists to remove, and it forces a single SQL engine on every domain. See [lakehouse](../lakehouse/README.md) for the centralized counterpart and when it's the right call.
- **Per-domain physical data copies / per-domain S3 buckets with replication.** Copies drift, double storage cost, and destroy single-source-of-truth. Mesh shares one Iceberg copy and governs *access*, not *replication*.
- **Governance by review board.** Human review of every publish does not scale to 30 domains shipping daily; it is exactly the latency the mesh removes. Governance must be computational.
- **Delta Lake.** A reasonable alternative, but Iceberg's engine-neutral REST catalog matters more in a multi-team, multi-engine mesh than Delta's tighter Spark integration.

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Domain owns its pipeline + on-call | Domain context lives with the producer; no central bottleneck | Uneven maturity across domains; some teams ship poor products until the paved road forces quality |
| Federated computational governance (OPA gate) | Uniform PII/retention/semantic rules enforced automatically | Up-front investment in policy authoring; a too-strict gate stalls publishing and breeds shadow pipelines |
| Single Iceberg copy, read in place | No drift, no duplicate storage, cross-domain joins are free | Noisy-neighbor read contention; one domain's bad query plan can saturate a shared Trino cluster |
| Self-serve platform (thin) | Platform scales sublinearly with domains | Requires real product engineering on the platform team; a thin platform with no paved road just shifts chaos to domains |
| Global `customer_id` standard | Cross-domain joins actually join | Negotiating the standard across domains is slow and political; the guild is a real org cost |
| Contract-first publishing | Breaking changes caught in CI, not in prod dashboards | Contract overhead discourages quick experiments; needs a low-friction "bronze/unstable" tier |

## Failure Modes

- **Schema break slips past the gate via a new column with a default.** A domain adds `discount_code` as nullable — backward-compatible per the registry, but a consumer's `SELECT *` materialization now has an extra column and their downstream schema assertion fails. *Detection:* consumer-side GE check on column set; OpenLineage diff flags the new field. *Mitigation:* consumers pin to explicit projections and a product version; producers bump minor version and announce via catalog subscription.
- **Federated `customer_id` definitions diverge.** Orders stores it as INT, Customer as a zero-padded string; joins silently produce zero rows. *Detection:* a cross-product referential-integrity check (`orders_fact.customer_id` must exist in `customer_dim`) run nightly; match rate drops below 99%. *Mitigation:* the semantic-type Rego rule rejects any `customer_id` column not declared as the federated `external_id_18` type at publish.
- **Orphaned data product.** A team reorgs; nobody owns `legacy_clickstream`; its freshness SLO breaches and pages a rotation that no longer exists. *Detection:* catalog ownership-staleness check (no commit to contract in 90 days, on-call rotation empty). *Mitigation:* products require a live owning group; orphan detection auto-files a deprecation ticket and demotes the product to bronze.
- **Small-file explosion from streaming MERGE.** A domain's Structured Streaming job commits every 30s, producing thousands of tiny Parquet files; consumer query planning time on that product climbs from 2s to 90s. *Detection:* Iceberg metadata metric `files-count` per partition; query planning latency in Trino. *Mitigation:* scheduled `rewrite_data_files` compaction (target 256 MB) and `expire_snapshots`; this is a platform-provided maintenance job the domain opts into.
- **Read contention on shared Trino.** One domain runs an unbounded cross-join; the shared cluster's queue backs up and every gold-tier product breaches its read SLO. *Detection:* Trino resource-group queue depth, query memory-per-node alerts. *Mitigation:* resource groups per domain with hard memory/concurrency caps; gold-tier consumers get a reserved group.

## Scaling Strategy

- **Horizontal (data):** Each product scales independently — Iceberg hidden partitioning (e.g. `days(event_ts)` + `bucket(16, customer_id)`) keeps file pruning effective as a single product grows past 100 TB. Add Kafka partitions per CDC source; scale each domain's Spark executors on its own EMR/Glue cluster without touching neighbors.
- **Horizontal (org):** This is the real scaling axis. Onboarding domain #31 should require zero platform-team work — a `cookiecutter` template scaffolds the contract, CI policy gate, and catalog registration. If adding a domain requires a platform ticket, the mesh is failing.
- **Vertical:** Right-size each domain's compute to its product tier — gold-tier streaming products get reserved compute; bronze batch products run on spot. Tune `read.split.target-size` and compaction target file size (256 MB) per product based on query patterns.
- **Platform scaling:** The platform plane must scale sublinearly with domain count. Catalog, registry, and policy engine are shared horizontal services. The signal that the platform team is becoming the bottleneck again: ticket queue depth from domains trending up — that means the paved road has a gap and needs a new self-serve capability.

## Cost Considerations

- **Storage:** One Iceberg copy is the headline saving versus per-domain replication. Enforce `expire_snapshots` (keep 7 days for gold, 1 day for bronze) and `remove_orphan_files` — abandoned snapshots from frequent MERGE are a silent S3 bill. Lifecycle bronze raw data to S3 Glacier after 30 days.
- **Compute:** Domain-owned compute makes cost *attributable* — every Spark/Trino job is tagged with the owning domain, enabling per-product chargeback. This is the FinOps win of the mesh: cost has a clear owner. Batch on spot, streaming/gold on reserved.
- **Egress / cross-AZ:** Co-locate the Trino query layer with S3 in-region. Cross-domain joins are free in compute terms (no copy) but generate S3 GET volume — cache hot dimension products (`customer_dim`) in a query-result cache.
- **The compaction tax:** Small-file compaction is a recurring cost that domains underestimate. Bake it into the per-product cost model so the chargeback reflects true cost, not just job runtime.
- **Hidden cost — the guild:** Federated governance is real headcount (platform + a fraction of each domain). Budget it explicitly; it is cheaper than the alternative (incoherent data) but it is not free.

## Operational Considerations

- **On-call is federated.** Each domain owns the rotation for its products. An SLO breach (freshness, quality, availability) pages the *producing* domain — not a central data team. The platform team is on-call only for the substrate (catalog, registry, policy engine, shared Trino).
- **SLOs are declared in the contract and enforced by the platform.** Gold: 99.9% availability, 15-min freshness. Silver: 99.5%, 1-h. Bronze: best-effort. The catalog shows live SLO compliance per product; chronic breach triggers an automatic tier demotion.
- **Runbooks per failure class:** replay a CDC product from a Kafka offset; reprocess a product from an Iceberg snapshot via time travel (`FOR VERSION AS OF`); roll back a bad publish by reverting to the prior snapshot; quarantine a product that's failing quality so consumers fail fast rather than read garbage.
- **Governance review cadence:** the federated guild meets to propose new global rules (new PII categories, new semantic types). Rules ship as versioned OPA bundles; domains get a deprecation window before a new gate becomes blocking. See the [governance architecture](../governance/README.md) for the policy and lineage machinery in depth.
- **Producer-consumer contract change protocol:** breaking changes require a new major product version published alongside the old; the catalog tracks consumers (via lineage) so the producer knows exactly who to notify and when the old version can be retired.

## Alternative Designs

| Alternative | When it wins | Why not the default here |
|-------------|--------------|--------------------------|
| Centralized lakehouse (one team owns all pipelines) | < 50 producing engineers, few domains, strong central data team | Recreates the bottleneck; central team lacks domain context. See [lakehouse](../lakehouse/README.md). |
| Warehouse-only (Snowflake/BigQuery, central) | SQL-first BI org, modest data volume, no ML/multi-engine need | Single engine forced on every domain; no in-place open-format interop |
| Hub-and-spoke (central platform + domain marts) | Mid-stage org transitioning toward mesh | Marts still depend on central modeling; partial bottleneck remains — a valid stepping stone, not the end state |
| Pure event-driven (everything is a Kafka topic, no tables) | Sub-second cross-domain consumption is the dominant need | Analytical joins and reproducibility are painful without tables; better paired with [streaming](../streaming/README.md) for the hot path only |
| Data fabric (metadata-driven virtual integration) | Many legacy sources you cannot migrate | Virtualization adds query latency and a central abstraction layer; mesh prefers materialized, owned products |

## Interview Discussion Notes

When I present this to a CTO, I lead with the *org problem*, not the tech: "Your data team is a ticket queue because they own pipelines they don't understand. Mesh moves ownership to the teams with the context, and replaces the review committee with a CI gate." That framing lands because every engineering leader has felt the central-team bottleneck.

Then I draw the boundary that most people get wrong: **the platform team builds a paved road, it does not build pipelines.** If the platform is still writing domain ETL, you have a centralized lakehouse wearing a mesh t-shirt. The proof point is onboarding domain #31 with zero platform tickets.

I make "federated computational governance" concrete immediately — it is the phrase that sounds like consultancy fluff until you show the Rego rule that blocks a publish because `customer_id` has the wrong semantic type. Governance as code, running in CI, is the whole game.

The honest caveat I always raise: **mesh is an organizational commitment, not a tool purchase.** It fails when imposed top-down on an org under ~50 engineers, or when the platform team can't actually build self-serve product. If the company isn't there yet, I recommend the hub-and-spoke stepping stone and revisit when domain count and team friction justify the federation cost. A principal who pitches mesh to a 20-person data org is selling complexity nobody needs — and saying that out loud is what earns the CTO's trust.

I close with metrics that prove it works: time-to-publish a new product (target < 1 day), platform-ticket queue depth (should trend to zero per domain added), and cross-domain join match rates (the canary for federated-key drift).
