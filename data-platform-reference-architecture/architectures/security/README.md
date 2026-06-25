# Data Platform Security & Access Control Architecture

> A defense-in-depth model where identity, policy, encryption, and tokenization are enforced once at the table/catalog layer and honored by every engine — Spark, Trino, Flink, and the warehouse — instead of being re-implemented per pipeline.

## Problem Statement

The failure mode I keep seeing is policy fragmentation. A column called `ssn` gets masked in the Trino BI path because someone wrote a view, but the same column is wide-open to a Spark batch job reading the Parquet files directly through `s3://`. Three teams each invent their own row filter. Tokenization happens in one ingestion pipeline and not another. When an auditor asks "who read taxpayer SSNs in the last 90 days, and through which engine," nobody can answer in under a week.

For a platform holding tax, payroll, and bank-linked financial data (SOX, PCI-DSS, GLBA, and per-state PII regimes all in scope), the requirement is not "add security." It is: **one policy decision point, enforced at the storage/catalog boundary, that every compute engine is structurally unable to bypass, with a tamper-evident audit trail of every grant and every access.**

Concretely this architecture answers four questions with a single source of truth:

1. **Authentication** — who is this principal (human or workload), proven by a short-lived federated token, not a long-lived key?
2. **Authorization** — is this principal allowed to read this table / column / row, evaluated at query time against versioned policy?
3. **Protection at rest and in transit** — is the sensitive value encrypted (envelope/KMS) and is the PII tokenized so even a raw-file reader sees a surrogate, not the cleartext?
4. **Accountability** — is every grant change and every data access logged immutably for forensics and compliance attestation?

## Requirements

| Category | Requirement |
|----------|-------------|
| Authorization latency | Policy decision adds < 15 ms p99 to query planning; no per-row callout to an external PDP for analytical scans |
| Token TTL | Human STS sessions ≤ 1 h; workload roles ≤ 15 min; no static IAM users for data access |
| Coverage | 100% of catalogs (Glue/Polaris/Unity) behind the same policy engine; zero "shadow" `s3://` paths with default-open ACLs |
| Encryption | AES-256 envelope encryption, per-domain KMS CMK, key rotation ≤ 365 days, separate keys for raw vs. tokenized zones |
| Tokenization | Format-preserving tokens for PII (SSN, EIN, PAN); detokenization gated by a separate authz scope and rate-limited |
| Audit completeness | ≥ 99.99% of access events captured; logs immutable (S3 Object Lock WORM), retained 7 years for SOX |
| Audit query SLA | "Who accessed column X between dates" answerable in < 5 min over 90 days of events |
| RBAC + ABAC | Role hierarchy with attribute overlays (data classification, region residency); ≤ 200 effective policies per domain |
| Revocation | Access revocation propagates to all engines within 5 min; emergency break-glass revoke in < 60 s |
| Availability | Policy engine 99.95%; degradation is **fail-closed** (deny on PDP unavailability for sensitive zones) |

## Architecture Diagram

```mermaid
flowchart TB
    subgraph IdP["Identity Plane"]
        OKTA[Okta / OIDC IdP]
        STS[AWS STS - short-lived creds]
        WLF[Workload Identity Federation]
    end

    subgraph Policy["Policy Plane - single decision point"]
        PAP[Policy Admin - RBAC + ABAC as code]
        PDP[Policy Decision Point<br/>Lake Formation / Ranger / Unity]
        CLASS[PII Classifier + Tag Catalog]
    end

    subgraph Protect["Protection Plane"]
        KMS[KMS - per-domain CMK<br/>envelope encryption]
        TOK[Tokenization Vault<br/>format-preserving]
    end

    subgraph Data["Enforced Data Plane"]
        RAW[(Raw Zone<br/>tokenized + encrypted)]
        CUR[(Curated Iceberg<br/>column masks + row filters)]
        CAT[Catalog<br/>Glue / Polaris / Unity]
    end

    subgraph Compute["Compute - PEPs, cannot bypass"]
        SPARK[Spark batch]
        TRINO[Trino / Athena]
        FLINK[Flink streaming]
        WH[Warehouse]
    end

    subgraph Audit["Audit Plane - WORM"]
        TRAIL[CloudTrail + Lake Formation<br/>access events]
        SIEM[SIEM / Splunk]
        WORM[(S3 Object Lock<br/>7yr immutable)]
    end

    OKTA --> STS --> WLF
    WLF -->|assume role + tags| Compute
    PAP --> PDP
    CLASS -->|classification tags| PDP
    PDP -.->|grant decision at plan time| Compute
    Compute -->|read via catalog only| CAT
    CAT --> CUR
    CAT --> RAW
    KMS -->|data key decrypt| Data
    TOK -->|detokenize - separate scope| TRINO
    Compute --> TRAIL --> SIEM
    TRAIL --> WORM
    PDP --> TRAIL
```

The key structural property: **compute engines never touch object storage directly**. They authenticate via federated STS, present a catalog request, and the PDP (Lake Formation / Ranger / Unity Catalog) returns vended credentials scoped to exactly the columns and rows the principal may see. The data on disk is already tokenized and KMS-encrypted, so even a credential leak yields surrogates, not cleartext.

## Data Flow

1. **Authenticate** — A user logs into Okta; a workload (Spark job on EMR/EKS) uses workload identity federation. Both exchange an OIDC token for **short-lived STS credentials** with session tags carrying `team`, `data_classification_clearance`, and `region`.
2. **Classify on ingest** — As data lands in the raw zone, the PII classifier scans new columns (regex + ML-assisted for SSN/EIN/PAN/email) and writes classification tags (`pii:ssn`, `pii:pan`, `confidential`) into the tag catalog. Unclassified sensitive-looking columns are quarantined, not exposed.
3. **Tokenize + encrypt at write** — The ingestion Spark job calls the tokenization vault to replace raw PII with format-preserving surrogates before the write. The whole file is then envelope-encrypted with a per-domain KMS data key. Raw cleartext never persists to the lake.
4. **Author policy as code** — Policy admins define grants in Terraform/HCL: RBAC roles (`analyst`, `fraud_investigator`) plus ABAC overlays (`region = 'US' AND classification <= confidential`). These compile into Lake Formation / Ranger / Unity grants and are peer-reviewed in PRs.
5. **Decide at query plan time** — When Trino or Spark plans a query, the PDP evaluates the principal's tags against table tags and returns column masks, row filters, and **vended scoped credentials**. A `fraud_investigator` sees detokenized SSN through a gated path; an `analyst` sees `XXX-XX-####`.
6. **Enforce in the engine** — The engine receives credentials valid only for the permitted columns/partitions. There is no path to the underlying bucket outside this flow — bucket policies deny everything except the vending role.
7. **Log immutably** — Every grant change, every credential vend, and every access event streams to CloudTrail + Lake Formation audit logs, fanned out to the SIEM and copied to an S3 Object Lock (WORM) bucket with a 7-year retention lock.
8. **Detect + respond** — The SIEM runs detections (bulk PII export, off-hours access, detokenization spikes). Break-glass revocation can disable a role across all engines in under a minute.

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| Identity provider | Authenticates humans and federates workloads to short-lived creds | Security/IAM | Okta OIDC, AWS STS, IRSA / workload identity federation |
| Policy Decision Point (PDP) | Single point that evaluates RBAC+ABAC and vends scoped creds at plan time | Platform | AWS Lake Formation, Apache Ranger, Unity Catalog |
| Policy-as-code repo | Versioned, peer-reviewed grants; the only way policy changes | Platform + domain | Terraform, OPA/Rego for pre-merge validation |
| PII classifier + tag catalog | Detects and tags sensitive columns; drives ABAC | Platform | Macie / custom Spark scanners, Glue tags |
| KMS | Per-domain CMKs, envelope encryption, rotation, key-grant audit | Security | AWS KMS, per-zone CMK separation |
| Tokenization vault | Format-preserving surrogates; gated detokenization | Security | Protegrity / Vault FPE / in-house FPE service |
| Enforced data plane | Iceberg tables with column masks + row filters; locked-down buckets | Platform | Apache Iceberg, S3 bucket policies (deny-all except vending role) |
| Audit plane | Immutable capture, SIEM detections, compliance attestation | Security | CloudTrail, S3 Object Lock (WORM), Splunk |

## Technology Choices

**Lake Formation as the primary PDP (with Ranger for Hive/EMR legacy).** Lake Formation enforces column/row policy and vends credentials transparently to Athena, Redshift Spectrum, and EMR Spark via the LF tag-based access control model. For EMR/Trino on Hive tables not yet migrated, Ranger plugins enforce the same policy set. We treat both as expressions of one policy-as-code repo so a grant is defined once and compiled to both.

**Iceberg over Hive tables for new data.** Iceberg's hidden partitioning and metadata layer let row filters and column projection push down cleanly, and snapshot isolation means audit replay against a point-in-time table state is possible. See [../lakehouse/README.md](../lakehouse/README.md) for the table-format rationale.

**Format-preserving tokenization, not just masking.** Masking (`XXX-XX-1234`) is a display-time transform — the cleartext still exists at rest. FPE tokenization replaces the value before write, so a compromised file or a rogue `s3://` reader (if one ever slips past bucket policy) sees a surrogate that preserves length/format for downstream joins but is useless without the vault.

**Short-lived federated credentials, zero static keys.** Every long-lived access key is a future breach. STS sessions and IRSA mean a leaked credential is dead in ≤ 15 minutes.

What I rejected and why:

| Rejected | Why |
|----------|-----|
| View-based security (masked views per consumer) | Doesn't cover direct file/Spark access; explodes into hundreds of unmaintained views; no row-level ABAC |
| Application-layer authz only | Bypassed the moment anyone runs ad-hoc Spark or copies files; not auditable centrally |
| Full-table encryption with no tokenization | All-or-nothing decrypt; can't grant analysts non-PII columns; cleartext recoverable on decrypt |
| External per-row PDP callout (e.g., OPA on every row) | Kills analytical scan throughput; 100ms+ per decision is unusable for billion-row scans |
| Single org-wide KMS key | Blast radius — one key compromise exposes every domain; no per-domain rotation/revocation |

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Fail-closed on PDP outage | No silent data exposure during incidents | A PDP outage halts sensitive-zone queries — must run PDP at 99.95%+ with multi-AZ |
| Tokenize at write | Cleartext never at rest; rogue-reader-safe | Joins on tokenized keys need consistent tokenization across pipelines; detokenization is a latency/throughput cost |
| Centralized policy-as-code | One source of truth, peer-reviewed, auditable | Domain teams wait on PR review for grant changes; needs fast turnaround SLA or self-service guardrails |
| LF credential vending | Engines structurally can't bypass policy | Tighter coupling to AWS; multi-cloud needs Ranger/Unity equivalents |
| Per-domain KMS CMK | Small blast radius, independent rotation | More keys to manage; cross-domain reads need explicit key grants |
| Short STS TTL | Leaked creds expire fast | More token-refresh traffic; long-running Spark jobs need credential refresh logic |

## Failure Modes

- **PDP unavailable / Lake Formation throttling** — *Signal:* spike in `AccessDenied` with `LakeFormation` source, query planning latency climbing. *Mitigation:* multi-AZ PDP, client-side caching of policy decisions for non-sensitive zones (5 min TTL), explicit fail-closed for PII zones; page on PDP error rate > 1%.
- **Tokenization vault saturation on detokenize** — *Signal:* detokenize p99 > 200 ms, vault queue depth rising. *Mitigation:* rate-limit detokenization per principal, cache nothing (cleartext must not cache), pre-authorize bulk fraud-investigation jobs through a batch detokenize API, autoscale vault.
- **Classification miss → unprotected PII** — *Signal:* DLP scan flags cleartext SSN pattern in a curated table; classifier coverage metric drops. *Mitigation:* quarantine-by-default for new columns, weekly full-table DLP re-scan, block promotion to curated zone until classification tags exist.
- **Over-broad grant merged** — *Signal:* OPA pre-merge check fails, or post-merge drift detector finds a `*` grant. *Mitigation:* Rego policies reject wildcard grants and grants widening classification scope without a ticket; daily grant-diff report to security.
- **Stale revocation** — *Signal:* terminated employee's session still returning data. *Mitigation:* STS TTL ≤ 1 h bounds exposure; break-glass role disable propagates in < 60 s; reconcile IdP deprovisioning to role mapping nightly.
- **Audit gap** — *Signal:* CloudTrail delivery lag, event count anomaly vs. query count. *Mitigation:* monitor log delivery lag, alert on log volume deviation, WORM bucket replication; treat any audit gap as a P1.
- **KMS key policy misconfiguration** — *Signal:* mass `KMS AccessDenied` or, worse, a key usable cross-domain. *Mitigation:* key policies in Terraform with `tf plan` review, CloudTrail alarm on `PutKeyPolicy`, scheduled key-grant audit.

## Scaling Strategy

- **Horizontal (data plane):** Policy enforcement is stateless at the engine — add Trino workers or Spark executors freely; LF credential vending scales with the catalog, not the data volume. Partition pruning + Iceberg metadata keep row-filter evaluation cheap regardless of table size.
- **Vertical (policy plane):** Keep effective policies bounded — collapse per-user grants into role + ABAC tags so a domain stays under ~200 policies. Tag-based access (LF-TBAC) means adding a table inherits policy from its tags rather than requiring N new grants.
- **Tokenization throughput:** Scale the vault horizontally; shard token domains by data type. Cache token *encryption* (write path) is safe to batch; never cache decryption.
- **Organizational:** Federated policy authoring — each domain owns its grant repo subtree, security owns the Rego guardrails and the classification taxonomy. This avoids a security team becoming the bottleneck for every grant while keeping the invariants centrally enforced. Ties into [../governance/README.md](../governance/README.md) and [../data-mesh/README.md](../data-mesh/README.md).

## Cost Considerations

- **Tokenization vault** is the non-obvious cost — detokenization calls are billed per-operation in managed services (Protegrity) or carry compute cost in-house. Lever: gate detokenization to the few roles that need it; serve masked surrogates to the 95% of analysts who don't.
- **KMS** charges per API request for data-key generation/decrypt. With per-domain CMKs and envelope encryption, you cache the data key per file/partition rather than calling KMS per row — orders of magnitude fewer calls.
- **Audit storage** grows unbounded. WORM logs at 7-year SOX retention are the dominant long-tail storage cost. Lever: tier audit logs to Glacier Deep Archive after 90 days (keep them queryable via Athena over restored partitions), compress to Parquet, partition by date.
- **PDP overhead** is near-zero at scan time (decision is at plan time), so security adds negligible compute cost to the query path — the spend is in the vault and audit, not enforcement.
- **Egress:** Cross-region replication of WORM audit logs for DR is a real egress line item; replicate compressed Parquet, not raw JSON. See [../finops/README.md](../finops/README.md) for attribution.

## Operational Considerations

- **SLOs:** PDP availability 99.95% (fail-closed); policy-decision added latency < 15 ms p99; revocation propagation < 5 min; audit completeness ≥ 99.99%.
- **Runbooks:**
  - *Break-glass revoke* — disable a compromised role across LF/Ranger/Unity and force STS session revoke; documented single command, drilled quarterly.
  - *PDP outage* — confirm fail-closed engaged for PII zones, fail back non-sensitive zones to cached decisions, escalate to AWS if Lake Formation control-plane.
  - *Suspected exfiltration* — pull the access trail for the principal/column from WORM, freeze the role, snapshot the Iceberg table version they read.
  - *Classification incident* — quarantine the table, re-run DLP, backfill tokenization, file the disclosure timeline.
- **On-call:** Two rotations — platform on-call for PDP/catalog/engine enforcement, security on-call for detections and break-glass. Pages on PDP error rate, audit-log delivery lag, detokenization anomaly, and any wildcard-grant merge.
- **Reviews:** Quarterly access recertification (managers attest to their team's grants), annual KMS key rotation verification, and a continuous grant-drift report. Tie alerting into [../observability/README.md](../observability/README.md).

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| Warehouse-native security (Snowflake/Redshift RBAC + masking policies) | Single-engine, SQL-only org with everything in the warehouse | Doesn't cover Spark/Flink reading the lake directly; lock-in; no unified lake+warehouse policy |
| Application-tier authorization (service-layer RBAC) | Data only ever accessed through controlled APIs | Collapses the moment ad-hoc Spark/notebooks exist; not centrally auditable |
| Confidential computing / enclaves (Nitro Enclaves) | Processing third-party data you must prove you can't see | Heavy operational cost; overkill when tokenization + KMS meets the threat model |
| Differential privacy / synthetic data | Sharing analytics externally without re-identification risk | Solves a different problem (statistical disclosure), not internal access control |
| Per-pipeline encryption + ACLs | Tiny org, one team, few pipelines | No central policy, no ABAC, audit answer takes days — exactly the fragmentation this design eliminates |

## Interview Discussion Notes

- **Open with the invariant, not the tool list.** "Policy is decided once, at the catalog boundary, and no engine can bypass it." A CTO cares that the guarantee holds even when an engineer runs raw Spark — lead there.
- **Show you understand the difference between masking and tokenization.** Masking is display-time; tokenization is at-rest protection. For SOX/PCI data the at-rest property is what survives a bucket misconfiguration.
- **Be explicit about fail-closed.** State plainly that a PDP outage denies access to sensitive zones by design, and that you accept the availability cost (and mitigate with 99.95% multi-AZ) because the alternative — failing open — is a breach.
- **Have the audit answer ready.** "Who read SSNs in the last 90 days, through which engine?" — under 5 minutes from WORM logs via Athena. Compliance teams probe this; being able to answer it instantly is the credibility moment.
- **Name one real failure and the permanent fix.** A classification miss that put cleartext SSN in a curated table; the fix was quarantine-by-default plus blocking promotion until classification tags exist — process change, not just a one-off cleanup.
- **Quantify:** revocation under 5 min, STS TTL bounding leak exposure to 15 min for workloads, 7-year WORM retention, < 15 ms policy overhead. Numbers signal you've run this, not read about it.
