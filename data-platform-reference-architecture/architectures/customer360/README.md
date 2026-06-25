# Customer 360 Platform Architecture

> Principal-level reference architecture for unified customer identity, cross-channel behavioral graph, consent-aware data serving, and real-time profile resolution at enterprise scale.

---

## Problem Statement

Enterprise organizations with multiple products, channels, and systems accumulate fragmented customer views that become compounding business liabilities:

- **Identity fragmentation**: A single customer who signed up on web, downloaded the mobile app, and called support appears as 3–7 separate records across CRM, app database, support system, and marketing platform. Personalization engines target the same person with conflicting offers. Churn prediction models treat one customer as seven independent signals.
- **Consent compliance failure**: A customer updates their marketing opt-out in the mobile app. The web personalization engine, email platform, and ad targeting system each maintain independent consent stores. 48 hours later, the customer receives a marketing email — a GDPR violation carrying up to 4% of annual revenue in fines.
- **PII sprawl without governance**: Customer PII (email, phone, SSN, address) is copied into 15+ downstream systems without a central record of what exists where. A GDPR right-to-erasure request requires contacting 12 teams to manually delete records from each system. Average completion time: 27 days. Legal requirement: 30 days. One missed system causes a compliance failure.
- **SCD Type 2 history loss**: Customer attributes change over time (address changes, account tier upgrades). Systems storing only current values cannot answer: "What was this customer's tier when they made this purchase 6 months ago?" Dispute resolution, regulatory reporting, and fraud investigations all require historical snapshots.
- **Feature inconsistency at ML inference**: 8 ML models each compute "days since last purchase" independently from different data sources. They produce different values for the same customer at the same moment due to pipeline lag differences. Model A predicts "high risk", Model B predicts "low risk" for identical inputs. Both are deployed. Customer experience is incoherent.

**The consequence**: Without a Customer 360 platform, marketing efficiency drops 40–60% (de-duplicated reach), ML model accuracy is 15–25% worse than it could be on unified data, and GDPR compliance is managed through manual processes that scale to neither speed nor volume.

---

## Requirements

### Functional Requirements

| Requirement | Detail |
|-------------|--------|
| Identity resolution | Probabilistic + deterministic matching across all source system identifiers |
| Unified profile | Single customer record merging attributes from all systems |
| SCD Type 2 history | Full attribute history with effective dates, no data loss on update |
| Consent management | Real-time consent state per customer per channel per purpose, enforced at serving |
| PII classification | Automated tagging of PII fields, centralized inventory, GDPR/CCPA compliance |
| Cross-channel behavioral graph | Click, purchase, support, and lifecycle events unified by resolved identity |
| Real-time profile serving | Sub-100ms customer profile lookup by any identifier (email, phone, cookie_id) |
| ML feature consistency | Canonical feature definitions computed once, served consistently across all models |
| Lineage | Column-level lineage from source system to serving API |
| Right-to-erasure | End-to-end deletion within 24 hours, confirmation audit trail |

### Non-Functional Requirements

| Category | Target | Rationale |
|----------|--------|-----------|
| Profile freshness | p99 < 5 min from source event to profile update | Personalization and fraud use cases |
| Identity resolution latency | p99 < 200ms for real-time lookup | API-serving requirement |
| Storage scale | 500M+ customer profiles | Global enterprise customer base |
| Historical depth | 7 years attribute history | Tax / regulatory lookback requirement |
| Consent enforcement latency | p99 < 50ms consent check at serving | Real-time blocking of non-consented data use |
| Availability | 99.99% for profile serving API | Revenue-critical personalization |
| PII deletion SLA | 100% deletion within 24 hours | GDPR Article 17 |
| Audit trail | All data access logged with requester identity, purpose, timestamp | Regulatory audit readiness |

---

## Architecture Diagram

```mermaid
flowchart TB
    subgraph Sources["Source Systems"]
        CRM[CRM\nSalesforce]
        WEB[Web Analytics\nClickstream / GA]
        MOB[Mobile App\nSDK Events]
        SUP[Support System\nZendesk]
        ECOM[eCommerce\nOrder System]
        MKTG[Marketing\nMarketo / HubSpot]
        PAY[Payments\nStripe / Internal]
    end

    subgraph Ingestion["Ingestion Layer"]
        CDC_IN[CDC Ingestion\nDebezium]
        STREAM_IN[Stream Ingestion\nKafka / Flink]
        BATCH_IN[Batch Ingestion\nSpark]
    end

    subgraph Identity["Identity Resolution Layer"]
        DET[Deterministic Matching\nEmail / Phone / SSN exact match]
        PROB[Probabilistic Matching\nML-based fuzzy match]
        GRAPH[Identity Graph\nNeo4j / Neptune]
        GID[Global ID Service\nUUID assignment + lookup]
        MERGE[Profile Merge Engine\nSurvivorship rules]
    end

    subgraph Storage["Profile Storage Layer"]
        BRONZE_P[(Bronze Profiles\nRaw source records)]
        SILVER_P[(Silver Profiles\nCleansed + resolved)]
        GOLD_P[(Gold Profiles\nMerged + enriched)]
        SCD[(SCD Type 2 History\nIceberg time-partitioned)]
        CONSENT[(Consent Store\nPostgres + Redis)]
        PII_VAULT[(PII Vault\nEncrypted fields\nHashiCorp Vault)]
    end

    subgraph Serving["Serving Layer"]
        PROF_API[Profile API\nFastAPI / gRPC]
        LOOKUP[Identifier Lookup\nRedis + DynamoDB]
        FEAT[Feature Store\nTecton / Feast]
        SEG[Segmentation Engine\nSpark + dbt]
        EXPORT[Consent-Aware Export\nMarketing / Ads]
    end

    subgraph Governance["Governance and Compliance"]
        CONSENT_SVC[Consent Service\nCentral authority]
        PII_SCAN[PII Scanner\nPresidio]
        AUDIT_LOG[Audit Log\nImmutable S3 + CloudTrail]
        LINEAGE[Lineage\nOpenLineage + Datahub]
        ERASURE[Right-to-Erasure\nOrchestrated workflow]
        CLASSIFY[Data Classifier\nAuto-tag PII columns]
    end

    CRM --> CDC_IN
    ECOM --> CDC_IN
    PAY --> CDC_IN
    WEB --> STREAM_IN
    MOB --> STREAM_IN
    SUP --> BATCH_IN
    MKTG --> BATCH_IN
    CDC_IN --> BRONZE_P
    STREAM_IN --> BRONZE_P
    BATCH_IN --> BRONZE_P
    BRONZE_P --> DET
    BRONZE_P --> PROB
    DET --> GRAPH
    PROB --> GRAPH
    GRAPH --> GID
    GID --> MERGE
    MERGE --> SILVER_P
    SILVER_P --> SCD
    SILVER_P --> GOLD_P
    GOLD_P --> LOOKUP
    GOLD_P --> FEAT
    GOLD_P --> SEG
    LOOKUP --> PROF_API
    CONSENT_SVC --> CONSENT
    CONSENT --> PROF_API
    PII_VAULT --> PROF_API
    SEG --> EXPORT
    EXPORT --> CONSENT_SVC
    BRONZE_P --> PII_SCAN
    PII_SCAN --> CLASSIFY
    CLASSIFY --> PII_VAULT
    PROF_API --> AUDIT_LOG
    GOLD_P --> LINEAGE
    ERASURE --> PII_VAULT
    ERASURE --> LOOKUP
    ERASURE --> SCD
    ERASURE --> AUDIT_LOG
```

---

## Data Flow

1. **Multi-source ingestion**: Customer data arrives from 7+ source systems. CRM, eCommerce, and payment systems feed via Debezium CDC (sub-second lag). Web and mobile events stream via Kafka. Support and marketing systems batch-ingest nightly. All paths land in Bronze profile tables (Iceberg on S3).

2. **PII classification at Bronze**: A PII Scanner (Microsoft Presidio + custom ML classifiers) runs on every newly ingested Bronze table. It identifies and tags PII fields: email (PII-HIGH), phone (PII-HIGH), name (PII-MEDIUM), zip code (PII-LOW). Tags are written to the Data Catalog (Datahub). Sensitive field values are extracted, encrypted with customer-specific keys in HashiCorp Vault, and replaced with encrypted references in the main tables. Only the PII Vault holds plaintext values.

3. **Deterministic identity matching**: For each new or updated Bronze record, the Identity Resolution layer first attempts deterministic matching: exact match on normalized email, normalized phone (E.164 format), or hashed SSN. Matched records are linked in the Identity Graph with edge weight = 1.0 (certain match). A match creates or updates the Global Customer ID mapping.

4. **Probabilistic identity matching**: Records that do not deterministically match run through a probabilistic ML model (Fellegi-Sunter + gradient boosted classifier). Features: name similarity (Jaro-Winkler), address similarity (geocoded distance), device fingerprint overlap, behavioral sequence similarity. Pairs with match probability > 0.85 are linked in the Identity Graph with the match probability as edge weight. Pairs between 0.60 and 0.85 enter a human review queue.

5. **Identity Graph maintenance**: The Identity Graph (Neo4j or AWS Neptune) stores nodes (source identifiers: email, phone, cookie_id, device_id, account_id) and edges (match relationships). A connected component algorithm runs on the graph to identify all nodes belonging to the same resolved entity. Each connected component gets a Global Customer ID (GCID).

6. **Profile merge (survivorship rules)**: Multiple source records resolved to the same GCID are merged using explicit survivorship rules: (a) most recent non-null wins for contact info, (b) most authoritative source wins for static attributes (CRM beats clickstream for company name), (c) most specific wins for address. Conflicts are logged for manual review.

7. **SCD Type 2 history**: Every attribute change writes a new row to the SCD Type 2 history table in Iceberg. Schema: `gcid`, `attribute_name`, `attribute_value`, `effective_from`, `effective_to` (NULL for current). Partitioned by `gcid % 1000` for efficient point lookups. This enables: "What was customer X's account tier on purchase date Y?" as a `WHERE effective_from <= Y AND effective_to > Y` predicate.

8. **Gold profile materialization**: A Spark job aggregates all Silver records per GCID into a single wide Gold profile row: all current attributes, summary behavioral metrics (30/60/90-day purchase counts, LTV, churn risk score), consent flags. Written to Iceberg Gold table.

9. **Real-time serving index**: The Gold profile is synced to DynamoDB (primary key: GCID) for O(1) lookup. A reverse index in Redis maps each source identifier (email, phone, cookie_id) to GCID for identifier-to-profile resolution. Redis TTL = 24 hours with write-through on every GCID update.

10. **Consent-aware serving**: The Profile API checks the Consent Store (Redis-backed, sub-millisecond) for the requested customer and the requesting consumer's purpose before returning any data. If consent is absent for the requested purpose, the field is redacted in the response. The `consent_evaluated_at` timestamp is included in every API response. Consent is evaluated at request time — consent changes take effect immediately for all subsequent reads.

11. **Right-to-erasure workflow**: An erasure request triggers an orchestrated Airflow DAG: (1) Mark GCID as `erasure_pending` in Consent Store — all API responses immediately return redacted data. (2) Delete PII Vault entries for the GCID (key destruction makes all encrypted field references unresolvable). (3) Write tombstone records to all Iceberg tables. (4) Remove GCID from DynamoDB and Redis. (5) Purge ML feature store entries. (6) Write completion record to immutable Audit Log. Total SLA: 24 hours.

---

## Component Explanation

| Component | Role | Technology Choice | Why This Tech |
|-----------|------|-------------------|---------------|
| Identity Graph | Store identity resolution relationships | Neo4j / AWS Neptune | Native graph traversal for connected component identification; handles 500M+ nodes |
| Global ID Service | Canonical customer ID assignment and lookup | Custom service + DynamoDB | Deterministic UUID generation, atomic ID assignment, sub-millisecond lookup |
| Profile Merge Engine | Survivorship rules for attribute conflicts | Custom Spark job + dbt | Business logic in SQL (auditable, testable), Spark for scale |
| SCD Type 2 store | Full attribute history with temporal queries | Iceberg time-partitioned | Time travel, partition pruning on GCID, ACID merges |
| Consent Store | Real-time consent state per customer per purpose | Postgres (source of truth) + Redis (cache) | Postgres for auditability and ACID; Redis for sub-millisecond serving latency |
| PII Vault | Encrypted storage of sensitive field values | HashiCorp Vault | Envelope encryption, key rotation, access audit log, customer-specific keys |
| PII Scanner | Automated PII field detection | Microsoft Presidio + custom ML | Extensible NER-based detection, custom recognizers for domain-specific PII |
| Profile API | Unified customer profile serving | FastAPI + gRPC | gRPC for internal ML/data consumers (binary protocol), REST for external integrations |
| Identifier Lookup | Source ID to GCID resolution | Redis Cluster | Sub-millisecond p99, cluster mode for 500M identifier mappings |
| Feature Store | ML-consistent feature serving | Tecton / Feast | Online + offline store; feature versioning; backfill support for training |
| Segmentation Engine | Audience definition and export | Spark + dbt + Kafka | Complex Boolean rules over 500M profiles; incremental segment computation |
| Lineage tracker | Column-level data lineage | OpenLineage + Datahub | Trace any profile attribute from serving API back to source table and column |

---

## Technology Choices

### Identity Resolution: Deterministic + Probabilistic vs Deterministic-Only vs Third-Party

| Approach | Match Rate | False Positive Risk | Operational Complexity |
|----------|-----------|---------------------|----------------------|
| Deterministic only | 60–70% of records matched | Very low | Low |
| Probabilistic only | 85–95% of records matched | Medium (requires tuning) | High |
| Deterministic + Probabilistic (our choice) | 85–95% of records matched | Low (deterministic anchor reduces FP) | Medium |
| Third-party identity graph (LiveRamp, etc.) | Varies | Medium | Low (managed service) |

**Decision**: Deterministic first, probabilistic for remaining unmatched records. Deterministic matching on email/phone provides high-confidence links. Probabilistic ML extends coverage to records without shared identifiers (e.g., a user who browses anonymously then purchases). Using both keeps false-positive rates manageable — the deterministic match anchors clusters, probabilistic adds edges only within plausible clusters.

### SCD Type 2: Iceberg vs Purpose-Built Temporal Database

**Chose Iceberg with explicit SCD Type 2 schema**: Iceberg's time-travel queries answer snapshot-level questions, but SCD Type 2 is needed for attribute-level temporal queries ("what was the customer's address on this specific date"). Implementing SCD Type 2 in Iceberg gives SQL-queryable history, partition pruning, ACID updates, and integration with the rest of the lakehouse. A purpose-built temporal database (TimescaleDB, bitemporal DB) would be more semantically correct but adds another operational component and fragments the query surface.

### Consent Store: Custom Postgres + Redis vs Commercial CMP

**Chose custom Postgres + Redis**: Purpose-built CMPs (OneTrust, Cookiebot) are strong for web consent collection but lack the programmatic APIs needed for real-time consent enforcement at serving time — sub-millisecond latency enforcement for every profile API call. Our Consent Store: Postgres stores the consent audit trail (immutable append-only log), Redis stores current consent state as a hash per GCID checked at every API call. Trade-off: we own the consent collection UI.

---

## Tradeoffs

| What We Gain | What We Give Up |
|--------------|-----------------|
| Single customer truth across all systems | Identity resolution errors — false positives merge different customers; false negatives miss real duplicates |
| Real-time consent enforcement at serving | Consent check adds 5–10ms to every profile API call |
| Full attribute history (SCD Type 2) | Storage cost for 7 years of history on 500M customers is significant |
| PII centralized in Vault, not scattered in tables | Key management complexity — lost Vault keys mean permanently inaccessible data |
| Canonical ML features computed once | Feature store is another operational component to maintain and keep fresh |
| Erasure SLA < 24 hours | Erasure workflow must touch 8+ systems — orchestration complexity is high |
| Lineage from source to serving | Lineage metadata adds overhead to every pipeline; must be maintained as pipelines evolve |
| Probabilistic matching extends coverage | ML model requires training data, regular retraining, and a human review queue for uncertain matches |

---

## Failure Modes

### 1. Identity Resolution False Merge (Two Customers Merged into One)

**What happens**: Two customers with the same name and similar addresses (parent and adult child at the same address) are probabilistically matched with confidence 0.87. Their profiles are merged under one GCID. Customer A's purchase history is mixed with Customer B's. Customer B sees a personalized email referencing purchases they never made. If either customer is under fraud investigation, the merge corrupts the investigation.

**Detection**: Post-merge quality checks: monitor merge cluster size distribution — alert if any cluster exceeds 50 records (single customers rarely have 50+ identities). Customer support tickets flagging "wrong order history." ML model performance degradation on merged clusters.

**Recovery**: (1) Split the merged cluster: remove the probabilistic edge between the two nodes. (2) Re-run the merge engine for both GCIDs independently. (3) Reprocess downstream profile consumers for both GCIDs. (4) Issue correction notifications if personalized communications were sent. (5) Lower the confidence threshold for similar-address, same-name matches. (6) Add similar cases to human review queue retroactively.

### 2. Consent Store Cache Poisoning (Stale Consent Served)

**What happens**: A customer opts out of marketing at 9:00 AM. The Consent Store Postgres is updated immediately. The Redis cache entry for that customer was set at their last login yesterday with a 24-hour TTL. For the next 23 hours, the profile API serves the cached consent state: `marketing_email: true`. The customer receives a marketing email. GDPR violation.

**Detection**: Consent event audit log shows opt-out at 9:00 AM. Marketing email delivered at 11:00 AM. Reconciliation job comparing Postgres consent state to Redis cache shows divergence.

**Recovery**: (1) Implement write-through caching: every consent update in Postgres immediately invalidates and rewrites the Redis entry — TTL becomes a safety net, not the primary invalidation mechanism. (2) Recall the marketing email campaign if still in flight. (3) Document as a data incident, notify compliance. (4) Prevention: consent events published to a Kafka topic; a Flink consumer invalidates Redis entries in real-time upon consent changes, reducing stale window to < 1 second.

### 3. Identity Graph Inconsistency Under Concurrent Writes

**What happens**: Two concurrent ingestion jobs process two records for the same customer from different sources simultaneously. Both attempt to create a new GCID assignment. A race condition results in two GCIDs being assigned for the same customer. Downstream systems receive contradictory profile data — some see GCID-A, others see GCID-B. The duplicate is not detected for 6 hours until the next graph reconciliation run.

**Detection**: Monitor for GCIDs sharing a primary identifier (email, phone) in the identifier-to-GCID lookup table — this should never happen. Alert on any duplicate primary identifier mapping. Run reconciliation hourly.

**Recovery**: (1) Merge the two GCIDs: designate one as primary, merge all attributes using survivorship rules, update all downstream systems. (2) Delete the secondary GCID from all stores. (3) Audit downstream systems for records written with the secondary GCID. (4) Prevention: serialize GCID assignment using a distributed lock (Redis SETNX) on the normalized primary identifier. Atomic check-and-set prevents the race condition.

### 4. PII Vault Key Rotation Breaking Profile Reads

**What happens**: A planned key rotation applies new encryption keys to future writes. Old encrypted references in the Iceberg Silver table are not re-encrypted with the new key. On the next read, the Profile API attempts to decrypt PII fields using the new key — decryption fails. Profile API returns 500 errors for all customers whose records were written before the rotation.

**Detection**: Profile API 5xx rate spikes. Error logs show decryption failures. Monitoring alert on API error rate > 1%.

**Recovery**: (1) Roll back to the old Vault key version (Vault supports key version retention). (2) Run a Spark job to re-encrypt all existing PII references with the new key (Vault's `rewrap` operation). (3) Only then retire the old key version. (4) Prevention: key rotation follows the protocol — generate new key version, run re-encryption job, verify all records decrypt with new key, retire old version. Enforced as a required runbook step with sign-off.

### 5. Right-to-Erasure Fails on One System

**What happens**: An Airflow erasure DAG runs for customer GCID-12345. Steps 1–5 complete successfully (Vault key deletion, Iceberg tombstones, Redis removal, DynamoDB deletion, Feature Store purge). Step 6 — Elasticsearch profile purge — fails because the Elasticsearch cluster is temporarily unavailable. The DAG marks the task as failed. The GCID remains in Elasticsearch. The 24-hour GDPR deadline is breached.

**Detection**: Erasure DAG failure alert in Airflow. Compliance audit query on Elasticsearch finds records for GCID-12345 post-deadline.

**Recovery**: (1) Airflow is configured with 3 retries with 15-minute backoff for each erasure task. Most transient failures resolve within the retry window. (2) On persistent failure: manual escalation to Elasticsearch admin for direct document deletion via API. (3) Audit log records the delay and manual intervention. (4) Prevention: erasure tasks are idempotent — each task checks whether the record still exists before attempting deletion. Build a compliance dashboard showing erasure SLA compliance percentage.

### 6. Feature Store Stale Features Causing Model Divergence

**What happens**: The Feature Store's online serving layer (Redis) has a 6-hour TTL on `days_since_last_purchase`. A customer makes a purchase at 2:00 PM. The online feature is not refreshed until the next batch materialization at 6:00 PM. The fraud model running at 3:00 PM sees `days_since_last_purchase = 45` (stale). The actual value is 0 (just purchased). The model incorrectly classifies the customer as high-risk.

**Detection**: Feature freshness monitoring: compare online feature value to computed-from-source value for a sample of customers every 15 minutes. Alert if divergence exceeds the configured threshold for business-critical features.

**Recovery**: (1) For critical features (purchase-derived, account-tier), implement streaming feature materialization — a Flink job computes and writes features to the Feature Store within 60 seconds of the triggering event. (2) For non-critical features, hourly batch materialization is acceptable. (3) Feature freshness SLO is defined per feature in the Feature Registry, visible to all model consumers.

---

## Scaling Strategy

### 1M customers — Initial

- Single Postgres for identity graph and consent
- In-memory identity resolution (pandas + sklearn for probabilistic matching)
- Redis single instance for identifier lookup
- DynamoDB on-demand for Gold profiles
- Daily batch profile refresh
- 1 data engineer + 1 ML engineer

### 50M customers — Growth

- Neo4j Community or managed Neptune for identity graph
- Distributed identity resolution: Spark MLlib for blocking + Splink for probabilistic matching
- Redis Cluster (3 primary + 3 replica) for 500M identifier mappings
- DynamoDB provisioned with autoscaling for Gold profiles
- Tecton or Feast for online feature serving
- Hourly profile refresh + near-real-time for consent and purchase events
- 3–5 data engineers, 1 ML platform engineer, dedicated privacy engineer

### 500M customers — Enterprise

- AWS Neptune or dedicated Neo4j cluster for identity graph (500M+ nodes, 2B+ edges)
- Spark-native identity resolution at petabyte scale with partition-aware blocking
- Redis Enterprise (multi-region, active-active) for global identifier lookup
- DynamoDB global tables for multi-region profile serving
- Full Tecton deployment with streaming feature pipelines
- Separate serving clusters per criticality tier (fraud, personalization, analytics)
- Real-time consent enforcement via Kafka + Flink (sub-second consent propagation)
- Automated PII discovery on all new datasets
- Privacy engineering team (3+ engineers), compliance automation tooling

---

## Cost Considerations

### Where the Money Goes (50M customers)

| Cost Center | Estimated Monthly | Optimization Lever |
|-------------|------------------|--------------------|
| Neo4j / Neptune (identity graph) | $5,000–$12,000 | Reserved instances; prune stale identity edges quarterly |
| DynamoDB (Gold profiles) | $8,000–$18,000 | Reserved capacity for predictable read patterns; on-demand for spiky writes |
| Redis Cluster (identifier lookup + consent) | $4,000–$10,000 | Right-size based on hit rate; use ElastiCache reserved nodes |
| Iceberg on S3 (SCD + Silver + Gold) | $3,000–$8,000 | Intelligent tiering for old SCD history; partition pruning to reduce scan cost |
| Spark compute (profile refresh) | $5,000–$12,000 | Spot instances for batch refresh; incremental processing |
| HashiCorp Vault (managed) | $2,000–$5,000 | HCP Vault or self-managed on EKS; key operation count is the primary cost driver |
| Feature Store (Tecton / Feast) | $3,000–$8,000 | Shared cluster across ML teams; TTL tuning to reduce Redis memory |
| Profile API (EKS) | $2,000–$5,000 | Horizontal pod autoscaling; reserved for base load |
| **Total (estimated)** | **$32K–$78K/month** | 25–35% reduction with reserved capacity and incremental processing |

### FinOps Practices

- Cost per customer profile per month: target < $0.001/customer/month
- Attribute storage in SCD Type 2 is the largest long-term cost driver — enforce TTL on non-regulatory attributes (3 years vs 7 years for regulated)
- Monitor DynamoDB consumed read capacity per API endpoint — high-frequency callers pay for their own usage
- Implement request batching in Profile API: bulk lookups (100 GCIDs per call) reduce DynamoDB overhead by 80% vs individual lookups

---

## Operational Considerations

### SLOs

| Metric | SLO | Alert Threshold |
|--------|-----|-----------------|
| Profile API latency p99 | < 100ms (including consent check) | Alert at 200ms |
| Profile freshness (purchase events) | < 5 min from event to profile update | Alert at 15 min |
| Consent enforcement accuracy | 100% — no data served without consent | Alert on any consent bypass detection |
| Right-to-erasure completion | 100% within 24 hours | Alert at 20 hours (gives 4-hour buffer) |
| Identity resolution throughput | All new records processed within 30 min of ingestion | Alert at 60 min |
| PII Scanner coverage | 100% of new Bronze tables scanned within 1 hour | Alert on any unscanned table > 1 hour |

### On-Call Runbooks

1. **Profile API latency spike**: Check Redis hit rate → check DynamoDB consumed capacity → check for hot GCID (celebrity or test account with unusual traffic) → check EKS pod autoscaling status
2. **Consent bypass detection**: Immediately halt the affected data flow → identify root cause (cache staleness, missing consent check, wrong consent key) → audit recent API calls from that consumer → notify compliance team within 30 minutes
3. **Erasure SLA at risk**: Check Airflow DAG status → identify which system is failing → escalate to system owner → if < 4 hours remaining, manual deletion override → document all actions for compliance audit
4. **Identity graph performance degradation**: Check Neptune/Neo4j CPU and memory → check for runaway traversal queries → review recent identity resolution job output for cluster size anomalies
5. **Feature freshness breach**: Identify which feature and which consumer → check streaming feature pipeline status → check Flink job health → for batch features, trigger ad-hoc materialization run

---

## Alternative Designs

### Alternative 1: Commercial Customer Data Platform (Segment, mParticle)

Buy a commercial CDP to handle identity resolution, profile unification, and audience building.

**Pros**: Faster time-to-value, pre-built connectors to 300+ sources and destinations, managed infrastructure, built-in consent management.

**Cons**: At 50M+ customers with complex identity resolution requirements, CDP per-profile pricing becomes prohibitive ($200K–$1M+/year). Data leaves your security boundary. Customization for complex survivorship rules is limited. ML teams need raw data access that CDPs do not always provide.

**When to choose it**: B2B companies with < 1M customers, primarily digital channels, no custom ML requirements, need fast deployment. Revisit the build decision at 10M+ customers.

### Alternative 2: Warehouse-Centric Customer 360 (dbt + Snowflake)

Build the Customer 360 entirely in Snowflake using dbt for transformations and Snowflake ML for identity resolution.

**Pros**: Simpler stack (one warehouse, one transformation tool), strong SQL analyst access to all profile data, no separate serving infrastructure for batch use cases.

**Cons**: Snowflake cannot serve sub-100ms profile lookups — every profile API call would require a Snowflake query. Identity resolution in SQL is limited; probabilistic ML-based matching requires Python. Consent enforcement latency in Snowflake is seconds, not milliseconds.

**When to choose it**: Analytics-heavy Customer 360 with no real-time serving requirement. If the primary consumers are BI tools and marketers (not real-time personalization APIs), a warehouse-centric approach is simpler and sufficient.

### Alternative 3: Event-Sourced Microservices Identity Graph

Each domain service maintains its own customer reference, linked via an event-sourced identity resolution service. No centralized profile store.

**Pros**: True domain ownership. No central monolith. Each service evolves its own customer model independently.

**Cons**: Identity resolution becomes eventual — different services see different customer views at the same moment. Cross-domain ML (churn model combining purchase + support + marketing signals) requires joins across service boundaries. GDPR erasure requires coordinating with every service independently.

**When to choose it**: Early-stage company where domain autonomy is the highest priority. Revisit as GDPR compliance requirements and ML sophistication increase.

---

## Interview Discussion Notes

**Q1: How do you handle identity resolution when two customers share an email address (e.g., a couple sharing a family account)?**

Shared email is a false positive risk: merging on email alone combines a family sharing `family@gmail.com` into a single entity. Our approach: (1) Email is a deterministic signal but we weight it by uniqueness. Freemail domains with common-name local parts are down-weighted in the probabilistic model. (2) Email alone is insufficient to trigger a merge — a second corroborating signal (same device fingerprint, same billing address) is required. (3) Shared-email accounts become a "household cluster" — two GCIDs linked by a shared-email edge with a `shared_identifier: true` flag. Consumers choose whether to treat the household as a unit or as individuals.

**Q2: Walk through how you handle SCD Type 2 at 500M customers with millions of attribute updates per day.**

The naive SCD Type 2 pattern (UPDATE SET effective_to = now WHERE effective_to IS NULL, then INSERT new row) requires two writes per update at massive scale. Our Iceberg approach: (1) SCD Type 2 is modeled as a streaming insert-only table — no UPDATEs. Each attribute change is an append: `(gcid, attr_name, new_value, effective_from=now, effective_to=NULL)`. (2) The previous row's `effective_to` is set using Iceberg's `MERGE INTO` with a predicate on GCID + attribute_name + `effective_to IS NULL`. Iceberg MoR mode means this is a delta-file append, not a full file rewrite. (3) Iceberg partition pruning on `gcid % 1000` means queries for a specific customer scan < 0.1% of the table. (4) A view applies the temporal predicate: `WHERE effective_from <= target_date AND (effective_to > target_date OR effective_to IS NULL)`.

**Q3: A marketing team wants to build a segment of "high-value customers in California who haven't purchased in 90 days." How does your architecture serve this?**

The Segmentation Engine builds on the Gold Profile table in Iceberg: (1) SQL definition: `SELECT gcid FROM gold.customer_profiles WHERE state = 'CA' AND ltv_12m > 1000 AND days_since_purchase > 90`. (2) Iceberg partition pruning on `state` reduces the 500M profile scan to ~5M rows for California. (3) The resulting GCID list is written to a Segment table. (4) Before export, the Consent-Aware Export service checks each GCID's consent for `purpose: marketing_email`. GCIDs without consent are excluded from the export file. (5) The segment definition is version-controlled in dbt, reviewed by the privacy team, and the export is logged in the Audit Log with the purpose, requester, and count. No PII leaves without consent enforcement and audit.

**Q4: How do you ensure ML features in the Feature Store are consistent between training and serving?**

Training-serving skew is the most common cause of model degradation in production. Our approach: (1) All features are defined in the Feature Registry with a canonical SQL or Python definition. Both training data generation (offline store) and online serving (online store) use the same feature computation code. (2) Tecton's feature pipelines materialize to both offline (Iceberg/S3) and online (Redis) stores from the same transformation logic. (3) Feature freshness is monitored: for each feature, we compare the online store value to the recomputed value from source data. Divergence > 5% triggers an alert. (4) Training datasets use point-in-time correct joins: for a training event at timestamp T, the feature value is what was in the online store at time T — not the current value. This prevents data leakage and ensures training mirrors serving conditions exactly.

**Q5: A customer requests their data under GDPR Article 15 (right of access). How do you generate the response?**

The Subject Access Request (SAR) workflow: (1) The SAR triggers an Airflow DAG that queries all systems for this GCID. (2) The Identity Graph returns all source identifiers for this GCID — which source systems have their data. (3) The SCD Type 2 history table returns the full attribute history. (4) The behavioral event log returns all events attributed to this GCID across all channels. (5) The Audit Log returns all accesses to this customer's data (who, when, purpose). (6) PII Vault decrypts all sensitive fields for inclusion in the response. (7) The Consent Store returns the full consent history: when they consented, to what, via which channel. (8) All of this is compiled into a structured JSON response delivered via a secure link within the legally required 30 days. This is only possible because the Customer 360 architecture centralizes all customer data under a single GCID — without it, the SAR requires manual outreach to 12+ team owners.

**Q6: How do you prevent the identity graph from degrading into one giant connected component as probabilistic edges accumulate?**

Graph collapse is a real risk in probabilistic identity resolution — transitivity causes unrelated customers to link through chains of individually plausible matches. Mitigations: (1) Confidence thresholds are conservative (0.85+). Below 0.85, records go to human review, not auto-merge. (2) Maximum cluster size constraint: if adding an edge would create a cluster with > 100 identifiers, it goes to human review. Single customers realistically have < 20 identifiers. (3) Graph reconciliation runs weekly: we recompute cluster memberships from scratch using only edges with confidence > 0.90. Edges without supporting evidence are aged out using TTLs. (4) Feedback loop: customer support tickets flagging merged account errors feed back as negative training examples to the probabilistic ML model.
