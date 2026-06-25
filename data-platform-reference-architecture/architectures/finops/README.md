# FinOps for Data Platforms

> A cost-attribution and accountability plane that turns raw cloud billing into per-query, per-team, per-product unit economics — and feeds that signal back into the warehouse, the scheduler, and the table layout.

## Problem Statement

A data platform's cloud bill is the sum of thousands of decisions nobody can see at the time they're made: a `SELECT *` against a 4 TB Iceberg table with no partition filter, a Spark job that ran with 200 r6g.4xlarge executors and used 8, a Databricks SQL warehouse left on auto-stop = 60 minutes, an S3 bucket accumulating 900 million 12 KB files because compaction never ran.

The line-item bill from AWS (Cost and Usage Report, CUR) tells you *what* you spent — `$1.4M on EC2, $380K on S3, $220K on data transfer` — but not *who* spent it or *why*. By the time finance flags a 40% MoM jump, the query that caused it ran six weeks ago and the engineer who wrote it has shipped four more.

The technical problem is **attribution and feedback latency**. Billing data is the wrong granularity (account/service level), arrives late (CUR drops up to 24h after spend), and is disconnected from the platform primitives engineers actually control: queries, jobs, tables, partitions. FinOps for data is the system that:

1. Attributes every dollar to a `team / data_product / pipeline / query` with <24h latency.
2. Computes **unit economics** — cost per pipeline run, cost per 1K dashboard loads, cost per TB scanned — not just gross spend.
3. Closes the loop: pushes anomalies to the team that caused them and enforces guardrails (query timeouts, executor caps, warehouse auto-stop) before the spend happens, not after.

This is distinct from [governance](../governance/README.md) (who is *allowed* to access data) and from generic [observability](../observability/README.md) (is the pipeline *healthy*). FinOps asks: is this workload *worth what it costs*, and who owns the answer?

## Requirements

| Category | Requirement | Target |
|----------|-------------|--------|
| Attribution coverage | % of cloud spend mapped to an owning team/product | ≥ 95% (≤ 5% "unallocated" shared bucket) |
| Attribution latency | Time from spend to it appearing in the cost model | < 24h (CUR cadence), < 1h for query-level via warehouse logs |
| Granularity | Lowest unit cost is attributable to | single query / single job run |
| Anomaly detection | Time to detect a >30% day-over-day spend spike on any dimension | < 6h |
| Showback/chargeback freshness | Per-team cost dashboard staleness | < 24h |
| Forecast accuracy | Month-end forecast error by day 10 | < 10% |
| Guardrail enforcement | Query/job killed before exceeding budget cap | inline, p99 < 500ms decision |
| Scale | Billing rows processed (CUR hourly, all linked accounts) | 200M–1B rows/month |
| Reliability | FinOps pipeline availability (it's the source of truth for chargeback) | 99.9% |
| Cost of FinOps itself | The cost pipeline must not be a top-20 line item | < 0.5% of total spend |

## Architecture Diagram

The defining shape of this pattern: **multiple cost signal sources at different granularities and latencies** fan into a normalization layer keyed by a shared tag taxonomy, get joined against a resource→owner mapping, materialized into a unit-economics model in the lakehouse, and then split into two outputs — a *read path* (showback dashboards, forecasts) and a *write-back path* (guardrails that act on the platform).

```mermaid
flowchart LR
    subgraph signals["Cost Signal Sources (varying latency/granularity)"]
        CUR["AWS CUR<br/>(hourly, ~24h lag,<br/>resource-level)"]
        QL["Warehouse query logs<br/>(Databricks system.billing,<br/>Snowflake QUERY_HISTORY,<br/>Athena CloudTrail)"]
        SPK["Spark event logs<br/>+ EMR/k8s metrics<br/>(executor-hours, shuffle)"]
        S3M["S3 Storage Lens<br/>+ Inventory<br/>(bytes, object count, tier)"]
    end

    subgraph tags["Tag & Ownership Resolution"]
        TAX["Tag taxonomy<br/>team / product / pipeline / env"]
        MAP["Resource → Owner map<br/>(CMDB + git CODEOWNERS<br/>+ tag-policy fallback)"]
    end

    subgraph model["Cost Model (Iceberg lakehouse)"]
        NORM["Normalize & unit-convert<br/>($ per query, run, TB, GB-mo)"]
        FACT["fact_cost_attributed<br/>(grain: resource × hour × owner)"]
        UE["unit_economics marts<br/>cost/pipeline-run,<br/>cost/1K-dashboard-loads"]
    end

    subgraph out["Outputs"]
        SHOW["Showback / chargeback<br/>dashboards per team"]
        FC["Forecast + anomaly<br/>detection"]
        GUARD["Guardrails (write-back)<br/>query timeouts, executor caps,<br/>WLM/auto-stop policy"]
        ALERT["Anomaly routing<br/>→ owning team Slack/PagerDuty"]
    end

    CUR --> NORM
    QL --> NORM
    SPK --> NORM
    S3M --> NORM
    TAX --> MAP
    MAP --> FACT
    NORM --> FACT
    FACT --> UE
    UE --> SHOW
    FACT --> FC
    FC --> ALERT
    UE --> GUARD
    GUARD -.enforces.-> signals
```

The dotted line is the point of the whole pattern: the cost model writes policy *back* onto the systems that generate cost.

## Data Flow

1. **Land CUR.** AWS writes the Cost and Usage Report (Parquet, hourly granularity) to a billing S3 bucket on a 6–24h cadence. A daily Airflow DAG (`finops_cur_ingest`) reads only new manifest partitions, never the full historical re-export, and MERGEs into a bronze Iceberg table `bronze.cur_hourly`. CUR is *append with restatement* — AWS reissues prior days, so we MERGE on `(line_item_usage_account_id, line_item_resource_id, line_item_usage_start_date, line_item_line_item_type)`, not append.
2. **Land query-level signal.** Databricks `system.billing.usage` + `system.access.query` (or Snowflake `QUERY_HISTORY` joined to `WAREHOUSE_METERING_HISTORY`, or Athena query stats from CloudTrail + `bytes_scanned`) is pulled every 60 minutes into `bronze.query_cost`. This is the only path that gives sub-day, per-query attribution; CUR alone tops out at warehouse-level.
3. **Land Spark/EMR signal.** Spark event logs (`spark.eventLog.dir`) and EMR/EKS pod metrics give executor-hours, shuffle bytes, and the job→cost ratio per run. A small Spark job parses event logs nightly into `bronze.spark_run_cost`, keyed by `app_id` which is tagged with `pipeline_id`.
4. **Land storage signal.** S3 Storage Lens daily export + S3 Inventory give per-prefix bytes, object count, and storage class. This is what catches the small-file tax and un-tiered cold data that CUR shows only as an aggregate `StorageUsage` figure.
5. **Resolve ownership.** The `dim_resource_owner` table is built from three sources in priority order: (a) actual AWS resource tags (`team`, `data_product`, `pipeline_id`, `env`); (b) a CMDB / git CODEOWNERS join for resources the tag policy missed; (c) an account/prefix-prefix fallback rule. Anything still unresolved lands in `unallocated` and is reported as a coverage SLO miss.
6. **Normalize and attribute.** The silver job converts heterogeneous units to dollars (CUR is already dollars; query logs are credits×rate or bytes-scanned×price; Spark is executor-hours×instance-rate; S3 is GB-month×tier-rate), then joins to ownership to produce `fact_cost_attributed` at grain `resource × hour × owner`.
7. **Build unit economics.** Gold marts divide attributed cost by a business denominator: cost per pipeline run (join to Airflow run history), cost per 1K dashboard loads (join to BI tool logs), cost per TB scanned. These ratios — not gross dollars — are what surface waste.
8. **Detect, forecast, route.** A daily model computes per-dimension day-over-day deltas and a rolling forecast (Prophet/quantile regression on the gold marts). Anomalies > threshold route to the owning team via the same `dim_resource_owner` mapping — not to a central FinOps inbox.
9. **Write back guardrails.** Policy derived from the cost model is pushed to enforcement points: Databricks SQL warehouse auto-stop and statement timeouts, Spark `spark.dynamicAllocation.maxExecutors` caps per pipeline tier, Redshift WLM query monitoring rules, and S3 lifecycle policies for cold prefixes.

## Component Explanation

| Component | Role | Ownership | Key tech |
|-----------|------|-----------|----------|
| CUR ingest DAG | Idempotent MERGE of restated billing into bronze | Platform / FinOps | Airflow, Iceberg `MERGE INTO`, AWS CUR (Parquet) |
| Query-cost collector | Sub-day per-query attribution | Platform | Databricks `system.billing`, Snowflake `QUERY_HISTORY`, Athena+CloudTrail |
| Spark run profiler | Executor-hour and shuffle cost per job run | Platform | Spark event log parser, EMR/EKS metrics |
| Storage profiler | Per-prefix bytes, object count, tier | Platform | S3 Storage Lens, S3 Inventory |
| `dim_resource_owner` | Maps every resource to an owning team/product | Platform builds, domains maintain tags | Tag policy, CMDB, git CODEOWNERS |
| Cost model (silver/gold) | Normalize, attribute, compute unit economics | Platform / FinOps | Spark SQL, Iceberg, dbt |
| Anomaly + forecast | Detect spikes, predict month-end | FinOps | Prophet / quantile regression, scheduled job |
| Guardrail controller | Write policy back to enforcement points | Platform | Terraform, warehouse APIs, Spark configs |
| Showback dashboards | Per-team cost visibility | FinOps + consumed by domains | Looker / Databricks SQL / QuickSight |

## Technology Choices

**Iceberg as the cost-model store.** The fact table is restated daily (CUR reissues history), needs time-travel ("what did we think July cost, as-of August 1?"), and is queried by every team. Iceberg gives ACID `MERGE INTO` for the restatement, snapshot isolation so dashboards don't read mid-write, and hidden partitioning on `usage_date` so a team filtering to last 30 days prunes correctly. See [lakehouse](../lakehouse/README.md) for the table-format rationale in depth.

**AWS CUR over Cost Explorer API.** Cost Explorer is convenient but lossy — it aggregates and rate-limits, and you can't join it to your own query logs. CUR at hourly + resource granularity, with `resource_tags` columns enabled, is the only billing source detailed enough to attribute. Rejected Cost Explorer for the primary path; we still use its forecast API as a sanity check against our own forecast.

**Warehouse system tables for query-level cost, not CUR.** CUR sees a Databricks SQL warehouse as one EC2 line; it cannot tell you that one analyst's unbounded query burned 40% of the cluster. `system.billing.usage` joined to `system.access.query` (DBSQL), or `QUERY_HISTORY`+`WAREHOUSE_METERING_HISTORY` (Snowflake), is the only way to get per-query dollars. This is non-negotiable for chargeback fairness.

**dbt for the model layer.** The cost model is ~30 SQL transforms with strong testing needs (coverage %, no negative costs, owner resolution). dbt's `tests` and `exposures` map cleanly; the marts are SQL, not Spark-scale, so we don't pay for a cluster to run them.

**Rejected: a SaaS FinOps tool (CloudHealth/Apptio Cloudability/Vantage) as the system of record.** They're excellent for the AWS-billing slice and we use one for exec dashboards. But they don't ingest Spark event logs or warehouse query history, so they can't attribute at the grain that matters for a *data* platform — query and pipeline-run. They become a consumer of our `fact_cost_attributed`, not the source.

**Rejected: real-time streaming of cost.** Tempting, but CUR is fundamentally batch (hourly files, 6–24h lag) and the business decision cadence (kill a runaway warehouse, renegotiate a reservation) is hourly-to-daily. Sub-second cost streaming would be cost incurred *for the FinOps system* with no decision that consumes it. The one near-real-time need — kill a runaway query — is handled inline by warehouse WLM/timeouts, not by this pipeline.

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| Iceberg fact restated daily via MERGE | Correct cost as AWS reissues history; time-travel for audits | MERGE on 200M+ rows is the heaviest job in the pipeline; needs partition pruning + compaction |
| Multi-source attribution (CUR + query logs + Spark + S3) | Per-query/per-run granularity; catches what billing hides | 4 ingestion paths to keep healthy; reconciliation between sources is ongoing work |
| Tag-policy-driven ownership with CMDB fallback | Scales to thousands of resources without manual mapping | Untagged resources leak into `unallocated`; coverage is a perpetual SLO to defend |
| Showback before chargeback | Builds trust, surfaces waste without billing fights | Without dollars actually moving, some teams ignore showback until chargeback bites |
| Write-back guardrails | Closes the loop; prevents spend instead of reporting it | A wrong executor cap or aggressive timeout can break a legitimate job — guardrails need a tier system and override path |
| Unit economics (cost/run) over gross spend | Distinguishes "expensive because it does a lot" from "expensive because it's wasteful" | Requires a reliable business denominator; garbage denominators give garbage ratios |

## Failure Modes

| Failure | Detection signal | Mitigation |
|---------|-----------------|------------|
| CUR partition arrives late / partially | `finops_cur_ingest` finds fewer hours than expected; freshness check on `max(usage_start_date)` lags > 30h | DAG waits on the CUR manifest file, not a fixed clock; alerts if manifest absent by SLA; never compute chargeback off a partial day |
| AWS restates prior months (rare, large) | Row count for a closed month changes vs. snapshot | MERGE handles it correctly by design; alert finance that a closed-period restatement occurred so they don't double-book |
| Attribution coverage drops (new untagged resources) | `unallocated` % crosses 5% SLO | Block: anomaly routed to the team whose account spawned untagged resources; tag-policy CI in IaC fails the PR that creates untagged infra |
| Query-log collector falls behind | Gap in `bronze.query_cost` hours; per-query chargeback silently reverts to warehouse-average | Monitor max timestamp per source independently; fall back to CUR warehouse-level with a flag, never silently |
| Double-counting across sources | `fact_cost_attributed` daily total ≠ CUR daily total by > 2% | Reconciliation job: CUR is ground truth for dollars; query/Spark logs *allocate* CUR within a warehouse, they don't add to it. Enforce sum constraint in dbt test |
| Guardrail kills a legitimate job | Spike in failed runs for a pipeline right after a policy push | Guardrails are tiered (Tier-0 critical pipelines exempt); every kill is logged with the policy that fired; one-click override + 24h post-mortem |
| Cost-model pipeline itself becomes expensive | FinOps pipeline appears in its own top-20 report (it monitors itself) | Run marts on a right-sized SQL warehouse, not a Spark cluster; compact the fact table; the pipeline reporting on its own cost is a feature |

## Scaling Strategy

**Horizontal.** CUR ingest and the silver attribution job are embarrassingly parallel over `usage_date` partitions — add Spark executors and the daily MERGE window shrinks linearly until the MERGE target-side read dominates. At that point, partition the fact table on `(usage_date, line_item_product_code)` and run the merge per-product in parallel. Query-log collection scales per warehouse/account independently.

**Vertical / layout.** The fact table is the hot spot. Targets: 256–512 MB Iceberg data files, daily compaction (`rewrite_data_files`), sort/Z-order on `(owner_team, usage_date)` because every dashboard filters by team and date. Expire snapshots > 30 days (`expire_snapshots`) — time-travel beyond a month isn't worth the metadata bloat. Bronze CUR gets aggressive snapshot expiry; it's reproducible from S3.

**Organizational.** This is where FinOps scales or dies. The platform team owns the *plane* (ingestion, model, fact table, guardrail mechanism). Domain teams own their *tags and their numbers*. The lever that makes it work: chargeback dollars hit the domain's own budget, so accuracy becomes the domain's problem too. A central FinOps team that owns every team's cost number does not scale past ~30 teams — they become a bottleneck arguing about other people's bills. Federate the accountability, centralize the measurement.

## Cost Considerations

This pattern's job is to lower cost, so its own levers are the same ones it preaches:

- **Storage.** The biggest hidden data-platform cost is rarely a top-line item — it's the small-file tax and cold data on hot storage. The S3 profiler exists to surface exactly this: prefixes with millions of <1 MB objects (compaction missing) and TBs of data not accessed in 90 days still on Standard (lifecycle missing). Write-back enforces S3 lifecycle to Intelligent-Tiering / Glacier for cold prefixes.
- **Compute.** Per-pipeline executor caps (`spark.dynamicAllocation.maxExecutors`) sized from the *observed* p95 executor usage, not the requested. Spot/Graviton for batch (the FinOps pipeline itself runs on Graviton spot). Warehouse auto-stop at 5–10 min, not the default 60 — the single highest-ROI guardrail, usually 20–30% of warehouse spend is idle.
- **Reservations & commitments.** The forecast feeds Savings Plan / Reserved Instance / committed-use coverage decisions. Target ~70–80% commitment coverage on steady-state baseline, on-demand/spot for the spiky top. Over-committing is itself waste the model must flag.
- **Egress.** Cross-AZ Spark shuffle and cross-region reads are invisible in dashboards but real in CUR (`data transfer` line). Co-locate compute with the S3 bucket region; the attribution surfaces a pipeline whose transfer cost is disproportionate to its compute.
- **The meta-rule.** The FinOps pipeline must stay under 0.5% of total spend, and it reports on itself to prove it. A FinOps system that costs more than it saves is the worst kind of irony.

## Operational Considerations

- **SLOs.** Attribution coverage ≥ 95%; cost-model freshness < 24h; anomaly detection < 6h; month-end forecast error < 10% by day 10. These are dashboarded and the coverage SLO pages when breached because chargeback correctness depends on it.
- **On-call.** A platform engineer owns pipeline health (DAG failures, source-collector gaps, reconciliation breaks). Cost *anomalies* do not page platform — they route to the owning domain team. The distinction matters: platform is on the hook for the meter working, domains are on the hook for their bill.
- **Runbooks.** (1) *CUR didn't land* — check manifest, hold chargeback, backfill once present. (2) *Coverage dropped* — query `unallocated` grouped by account, find the new untagged infra, route to its owner. (3) *Reconciliation broke* — CUR is truth; find the source double-counting; the dbt sum-constraint test names it. (4) *Guardrail broke a job* — apply override, file post-mortem, re-tier the pipeline.
- **Close-of-month.** A "soft close" snapshot is taken at month-end and an explicit MERGE-driven "hard close" 5 days later once AWS stops restating, so finance books off a stable number. Both are Iceberg snapshots with retained tags for audit.
- **Governance overlap.** PII/access controls on cost data itself: per-team spend can be commercially sensitive. Row-level filters by team apply to showback dashboards — see [governance](../governance/README.md).

## Alternative Designs

| Alternative | When it wins | Why not the default here |
|-------------|--------------|--------------------------|
| Pure SaaS FinOps tool (Cloudability/Vantage) as system of record | Small org, mostly EC2/RDS, no big data engine | Can't attribute at query/pipeline-run grain for Spark/warehouse workloads — the grain that matters for a data platform |
| Cost Explorer + tag-based budgets only | Few teams, low maturity, just want guardrails | Tops out at service/tag granularity; no unit economics, no per-query fairness, no Spark visibility |
| Stream all cost signals real-time (Kafka/Flink) | A platform that bills external customers per-request in near-real-time | CUR is batch by nature; decision cadence is hourly-to-daily; real-time cost adds cost with no consumer. See [streaming](../streaming/README.md) for when this genuinely applies |
| Central FinOps team owns all numbers | Early-stage, < ~10 teams | Becomes a bottleneck and a blame-magnet; doesn't scale; kills the domain accountability loop |
| Per-engine native cost tools (Databricks system tables only) | Single-engine shop | Most platforms are multi-engine (Spark + warehouse + Athena); you need one normalized model across all of them |

## Interview Discussion Notes

How I'd present this to a CTO:

- **Lead with the gap, not the tooling.** "Your CUR tells you that you spent $1.4M on compute. It cannot tell you that one team's experimental notebooks are 18% of it. FinOps for data closes that gap at the grain engineers actually control — the query and the job." That framing lands because it's the CTO's actual frustration.
- **Show the loop, not the dashboard.** Any vendor demos a cost dashboard. The differentiator is write-back: the system that *prevented* the spend by capping executors and stopping idle warehouses, not the one that reported it after. Quantify: auto-stop at 10 min instead of 60 typically reclaims 20–30% of warehouse spend with zero engineering effort.
- **Make accountability the headline.** The hardest part isn't the pipeline, it's organizational: chargeback dollars must hit the domain's budget or nobody acts on showback. I'd be explicit that the platform owns the meter and the domains own their number — and that this is what makes it scale past 30 teams.
- **Defend coverage as the keystone metric.** If attribution coverage is 70%, every chargeback conversation devolves into "that's not mine." 95%+ coverage, enforced by tag-policy CI that fails the IaC PR, is what makes the numbers defensible.
- **A production story.** A 40% MoM spike that turned out to be a single unbounded `SELECT *` against a 4 TB table scheduled hourly — invisible at the warehouse level, obvious at the query level. The permanent fix wasn't a dashboard alert; it was a WLM query-monitoring rule that aborts queries scanning > 1 TB without a partition filter, plus routing the anomaly to the team that wrote it, not a central inbox.
- **Honest cost of the program.** I'd commit to the FinOps pipeline staying under 0.5% of total spend and reporting on itself — because a CTO has rightly seen "cost optimization initiatives" that cost more than they saved.
