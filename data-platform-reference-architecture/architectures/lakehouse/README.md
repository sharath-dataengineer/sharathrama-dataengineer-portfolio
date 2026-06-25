# Enterprise Lakehouse Architecture

> ACID tables on object storage. One copy of the data serves CDC upserts, BI, and ML feature pipelines — no lake-to-warehouse sync, no second storage tier.

---

## Problem Statement

The lakehouse exists to kill a specific, expensive pattern: the two-tier "lake feeds warehouse" topology where the same bytes live in S3 as Parquet *and* in Snowflake/Redshift as proprietary columnar storage, joined by a fleet of brittle copy jobs.

Concrete failures that pattern produces at scale:

- **You pay for the same data twice.** At 500TB, raw S3 (~$23/TB-month) plus a warehouse copy (~$40–46/TB-month) is roughly $30–35K/month in pure storage redundancy before a single query runs.
- **Freshness is hostage to the sync job.** The warehouse is only as current as the last successful load. A 2–6 hour SLA gap between "event happened" and "event queryable in the warehouse" is normal, and the reconciliation logic that papers over it is where most of the on-call pages come from.
- **The lake has no transactions.** Plain Parquet directories have no commit protocol. Two Spark jobs writing the same partition, or a job that dies mid-write, leave half-written files and orphaned `_temporary` directories. There is no atomic rollback — you restore from a backup and replay.
- **Listing cost dominates query planning.** A 10TB Hive-style Parquet table with millions of files spends 45–90 seconds in `LIST` calls and split planning before reading one byte. Add more data and planning time grows with file count, not data size.
- **GDPR erasure is a full table rewrite.** Without row-level deletes, "delete this user everywhere" means rewriting every partition that ever touched that user.

The lakehouse collapses both tiers into one: Apache Iceberg (or Delta) tables on S3 that are simultaneously the lake (cheap, open, multi-engine) and the warehouse (ACID, time travel, `MERGE INTO`, fine-grained deletes).

---

## Requirements

### Functional

| Requirement | Detail |
|-------------|--------|
| ACID commits | Snapshot isolation; failed writes leave no partial state |
| `MERGE INTO` / upsert | CDC streams reconciled into target tables by primary key |
| Row-level deletes | GDPR erasure and late-arriving corrections without full rewrite |
| Time travel | Query and roll back to any snapshot within retention (90 days) |
| Schema evolution | Add / drop / rename / reorder columns by field ID, no rewrite |
| Partition evolution | Change partition spec on a live PB-scale table without rewriting history |
| Multi-engine reads | Spark, Trino, Flink, Snowflake, Athena read the *same* tables |
| Quality gates | Row-level expectations at the Silver boundary; quarantine on fail |

### Non-Functional

| Category | Target | Rationale |
|----------|--------|-----------|
| Storage scale | 1PB+ per domain | 5-year horizon |
| BI query p99 | < 10s on 10TB Gold tables | Tableau/Looker timeout threshold |
| Operational query p99 | < 500ms on serving tables | App-facing reads |
| Bronze freshness (CDC) | < 5 min source-to-queryable | RPO for operational analytics |
| Gold freshness | < 1h end-to-end | Source commit to Gold visible |
| Pipeline availability | 99.9% | SLA-backed data products |
| RPO / RTO | 15 min / < 1h | Streaming cadence; time-travel rollback |
| Blended cost | < $25 / TB-month | Must beat warehouse-only TCO |
| Governance | Column lineage, PII tags, row/column ACLs | GDPR/CCPA |

---

## Architecture Diagram

This is not a generic five-box pipeline. The defining loop of a lakehouse is **CDC capture → `MERGE INTO` against an Iceberg table → atomic snapshot commit → catalog pointer swap**, plus the background maintenance jobs (compaction, snapshot expiry) that keep the table readable. The diagram models that loop and the medallion progression on top of it.

```mermaid
flowchart LR
    subgraph src["Source of truth"]
        PG[(OLTP\nPostgres/MySQL WAL)]
        EV[Event streams]
    end

    subgraph cap["Log-based capture"]
        DBZ[Debezium\nKafka Connect]
        SR{{Schema Registry\nBACKWARD_TRANSITIVE}}
        KAFKA[(Kafka topics\nper-table CDC)]
    end

    subgraph engine["Write path — Spark Structured Streaming"]
        BRZWRITE[append to Bronze\nraw CDC, immutable]
        MERGE[MERGE INTO Silver\nupsert by PK + delete flags]
        GE{Great Expectations\nrow-level gate}
        QUAR[(quarantine\ntable)]
    end

    subgraph table["Iceberg table internals — S3 + catalog"]
        BRONZE[(Bronze\nappend-only)]
        SILVER[(Silver MoR\nposition deletes)]
        GOLD[(Gold CoW\ndbt models)]
        SNAP[snapshot log\nmanifest list -> manifests -> data/delete files]
        CAT{{Catalog\nGlue / Nessie\natomic pointer swap}}
    end

    subgraph maint["Background maintenance"]
        COMPACT[rewrite_data_files\nbin-pack + zorder]
        EXPIRE[expire_snapshots\n90d retention]
        ORPHAN[remove_orphan_files]
    end

    subgraph read["Read path — same tables, many engines"]
        TRINO[Trino / Athena\nBI + ad-hoc]
        SPARKML[Spark / Feast\nML feature reads]
        SNOW[Snowflake\nexternal Iceberg]
    end

    PG --> DBZ --> SR --> KAFKA
    EV --> KAFKA
    KAFKA --> BRZWRITE --> BRONZE
    BRONZE --> GE
    GE -->|pass| MERGE --> SILVER
    GE -->|fail| QUAR
    SILVER -->|dbt incremental| GOLD
    BRONZE & SILVER & GOLD --- SNAP --- CAT
    COMPACT --> SNAP
    EXPIRE --> SNAP
    ORPHAN --> SNAP
    CAT --> TRINO
    CAT --> SPARKML
    CAT --> SNOW
```

The key insight the diagram encodes: reads never touch the write path. Every consumer goes through the catalog to a committed snapshot, so a half-finished `MERGE` or a running compaction is invisible to BI — the pointer only moves on a successful atomic commit.

---

## Data Flow

1. **Capture (sub-second).** Debezium reads the Postgres WAL / MySQL binlog and emits an ordered change event per row (`op` = c/u/d, `before`, `after`, LSN). Each event is serialized against an Avro schema registered in Confluent Schema Registry with `BACKWARD_TRANSITIVE` compatibility, then published to a per-table Kafka topic.
2. **Land in Bronze (append-only).** A Spark Structured Streaming job consumes each topic and appends raw change events to a Bronze Iceberg table partitioned by `ingest_date`. Bronze is never updated or deduplicated — it is the replayable log of record. The Spark checkpoint stores the last committed Iceberg snapshot ID, giving exactly-once semantics across driver restarts.
3. **Quality gate.** Great Expectations runs an expectation suite (not-null PKs, referential ranges, enum membership) on the incoming micro-batch. Failures route the offending rows to a `quarantine` table with `(topic, partition, offset, expectation, value)` and *do not* block the rest of the batch.
4. **`MERGE INTO` Silver (the lakehouse core).** Passing rows are deduplicated to one row per PK via `row_number() OVER (PARTITION BY pk ORDER BY lsn DESC)`, then applied to the Silver table:
   ```sql
   MERGE INTO silver.customers t
   USING staged s ON t.customer_id = s.customer_id
   WHEN MATCHED AND s.op = 'd' THEN DELETE
   WHEN MATCHED              THEN UPDATE SET *
   WHEN NOT MATCHED AND s.op != 'd' THEN INSERT *;
   ```
   Silver tables use **merge-on-read (MoR)**: updates/deletes write small position-delete files instead of rewriting base data, so write latency stays low under constant CDC churn.
5. **Snapshot commit.** Spark writes new data and delete files to S3, builds a new manifest list, and asks the catalog to swap the table's current-snapshot pointer atomically. If a concurrent writer already moved the pointer, the commit throws `CommitFailedException` and retries against the new base — readers never see a partial state.
6. **Silver → Gold (dbt incremental).** dbt models run on a schedule (15-min micro-batch for operational marts, hourly for analytics), reading Silver and writing **copy-on-write (CoW)** Gold tables. CoW pays a higher write cost to keep reads merge-free for the 10K+ daily BI queries.
7. **Maintenance (out of band).** Every few hours a *dedicated* Spark pool runs `rewrite_data_files` (bin-pack small files to ~512MB, z-order on hot filter columns), and daily jobs run `expire_snapshots` (90-day retention) and `remove_orphan_files`. These commits also go through the catalog and are invisible to in-flight reads.
8. **Read (any engine).** Trino plans queries against the committed snapshot using manifest statistics for file pruning. Snowflake reads the same tables as external Iceberg via the Glue catalog. Feast materializes ML features from Silver. No copies, no sync lag beyond the last commit.
9. **Lineage & governance.** Spark and dbt emit OpenLineage events at job start/complete/fail into Marquez; DataHub enriches with business metadata. PII detection (Presidio) tags columns and drives Lake Formation column-masking and row-filter policies.

---

## Component Explanation

| Component | Role | Ownership | Key Tech |
|-----------|------|-----------|----------|
| Table format | ACID, snapshots, schema/partition evolution | Platform | Apache Iceberg V2 |
| Object store | Durable data + metadata files | Platform | AWS S3 (11 9s, ~$23/TB-mo) |
| Catalog | Atomic pointer swap, schema, snapshot log | Platform | AWS Glue (prod) + Nessie (dev branching) |
| CDC capture | WAL/binlog → ordered change events | Platform | Debezium on Kafka Connect |
| Schema registry | Compatibility enforcement at publish | Platform | Confluent Schema Registry |
| Stream/batch compute | Bronze append + Silver `MERGE` | Platform | Spark Structured Streaming (EMR/Databricks) |
| SQL transforms | Silver → Gold business logic | Domain teams | dbt Core |
| Quality gate | Row-level expectations + quarantine | Domain teams | Great Expectations |
| Maintenance | Compaction, expiry, orphan cleanup | Platform | Iceberg `system.*` procedures |
| Query engine | BI + ad-hoc federation | Platform | Trino / Athena |
| Lineage | Column-level DAG | Platform | OpenLineage + Marquez → DataHub |
| Governance | PII tagging, row/column ACLs | Security + Platform | Presidio + AWS Lake Formation |

Maintenance is deliberately owned by the platform, not domain teams. Compaction and snapshot expiry are where a misconfigured retention silently deletes audit data — see [Failure Modes](#failure-modes).

---

## Technology Choices

### Table format: Iceberg vs Delta vs Hudi

| Criterion | Iceberg | Delta Lake | Hudi |
|-----------|---------|-----------|------|
| Multi-engine reads | Spark, Trino, Flink, Snowflake, Athena | Spark-native; Trino/others lag | Spark-primary |
| Partition evolution | Yes, no rewrite | No | No |
| Hidden partitioning | Yes (transforms by field ID) | No | No |
| Schema evolution | Full, by field ID | Partial | Partial |
| MoR / CoW | Both, per-table | Both | Both (write-heavy MoR) |
| Governance | Apache Software Foundation | Databricks-led | Apache, Uber-origin |

**Chose Iceberg.** Two reasons are decisive: (1) multi-engine portability — Trino, Spark, and Snowflake all read the exact same tables with no export step, which is impossible to give up once Snowflake users depend on it; (2) partition evolution — changing a 200TB events table from daily to monthly partitions is a metadata operation, not a petabyte rewrite. Delta is technically excellent but its strongest path is Spark/Databricks-first, and the Trino reader has historically trailed Iceberg's. Hudi's MoR is strong for write-heavy ingestion but its multi-engine read story is the weakest of the three.

### Compute: Databricks vs EMR vs self-managed Spark

**Databricks for production.** Photon delivers 3–5x on analytical scans at the same cluster size, Unity Catalog cuts governance plumbing, and managed autoscaling removes the ~40% steady-state over-provisioning typical of hand-tuned EMR. Cost premium is 2–3x raw EMR; justified by engineering time reclaimed. **Rejected self-managed Spark on EC2** — running your own autoscaler and spot-reclamation logic is a team's worth of toil for no differentiation. **EMR remains the choice** for cost-sensitive batch backfills on spot.

### Orchestration: Airflow vs Dagster vs Prefect

**Airflow** for ecosystem maturity and hiring pool. Past ~500 DAGs Dagster's asset-centric model (every dbt model as a software-defined asset) becomes compelling, and the dbt layer is structured to migrate cleanly. **Rejected Prefect** here only because the team already runs Airflow on EKS; for a greenfield team wanting less operational surface it is a reasonable default.

---

## Tradeoffs

| Decision | Upside | Downside |
|----------|--------|----------|
| One Iceberg tier replaces lake + warehouse | No sync jobs, no double storage, freshness = last commit | Must operate a catalog (Glue/Nessie) as a hard dependency for every read |
| MoR on Silver | Low-latency CDC writes via delete files | Read amplification until compaction merges base + deletes |
| CoW on Gold | Merge-free reads for high-QPS BI | Every update rewrites whole data files; expensive on churn |
| Snapshot isolation via optimistic concurrency | Lock-free writes, atomic rollback | Concurrent writers to a partition retry and can starve under contention |
| Hidden/evolvable partitioning | Fix partitioning mistakes without rewrites | Queries spanning old + new partition specs scan more files |
| Time travel + 90d retention | Free audit/rollback | Snapshot metadata and orphaned files accumulate; needs active expiry |
| Streaming micro-batches | Sub-5-min freshness | Generates thousands of small files/hour; compaction is mandatory, not optional |

---

## Failure Modes

### 1. Small-file accumulation (silent query-time degradation)
**Signature.** 60-second streaming micro-batches create thousands of files per partition; after a week a 100-partition table has ~700K files and Trino spends 45s in split planning before reading data. BI dashboards time out.
**Detect.** Track `files_count` and average file size from `table.files` / `snapshots` metadata; alert when avg file size in any partition drops below 64MB. Watch Trino planning time via the query history API.
**Mitigate.** `CALL system.rewrite_data_files(table => 'db.t', strategy => 'sort', sort_order => 'zorder(customer_id, event_date)')`. Schedule every 4h for high-churn tables; isolate on a dedicated Spark pool.

### 2. Poison-pill schema break
**Signature.** A source drops a required column or flips a type; downstream MERGE jobs fail, quarantine fills, Gold stops refreshing.
**Detect.** Schema Registry rejects `BACKWARD_TRANSITIVE`-incompatible schemas at publish time; alert on quarantine row count > 0 and rising Kafka consumer lag.
**Mitigate.** Identify the offending registry version; either roll back the producer or evolve the schema (add column with default, deprecate old). Replay quarantined offsets, then backfill the affected window from Bronze.

### 3. Commit conflict under concurrent writers
**Signature.** Two jobs `MERGE` the same partition; Iceberg's optimistic concurrency throws `CommitFailedException`; one wins, one retries.
**Detect.** Grep Spark logs for `CommitFailedException`; track Airflow task retry rate per table.
**Mitigate.** Tune `commit.retry.num-retries` / backoff. For persistent contention, serialize writers via Airflow dependencies, or write to an Iceberg branch and `fast_forward` on merge.

### 4. Catalog (Glue) outage
**Signature.** Glue returns 503; *every* read fails because snapshot resolution depends on the catalog. Trino, Spark, dbt all dark at once.
**Detect.** CloudWatch `GlueRequestRate` → 0; Spark `CatalogException`; pipeline failure rate > 20% pages.
**Mitigate.** Short outages: retry (Glue SLA 99.9%). Extended: fail over to Nessie on EKS holding a shadow of Iceberg metadata via DNS/config cutover. Post-incident: catalog dual-write to shrink blast radius.

### 5. Compaction OOM blocking the shared pool
**Signature.** Compaction on a 50TB table runs under-memory; executors OOM. The table stays consistent (compaction commit is atomic and simply doesn't happen), but the shared Spark pool is unresponsive for ~20 min, blocking production jobs.
**Detect.** Spark UI executor OOM; CloudWatch heap > 95% for >5 min; co-tenant Airflow tasks time out.
**Mitigate.** Kill the job — nothing is corrupted. Rerun with `--executor-memory 32g`, `spark.sql.shuffle.partitions=4000`, on a **dedicated** maintenance pool with resource quotas so maintenance can never starve ingestion.

### 6. Over-aggressive snapshot expiry deletes compliance data
**Signature.** `expire_snapshots` set to 7-day retention; a GDPR audit needs a 10-day-old snapshot that's gone.
**Detect.** `CALL system.ancestors_of(t, snapshot_id)` returns fewer ancestors than the retention policy promises.
**Mitigate.** Restore from S3/Glacier (Iceberg deleted metadata pointers, not necessarily the data files) and `register_table`. **Prevent.** Enforce a 90-day minimum retention for regulated tables via a CI check on Iceberg table properties.

---

## Scaling Strategy

**Vertical / data volume**
- **100GB (team):** one 8-node Spark cluster, Airflow on a VM, Glue catalog, one S3 bucket with three prefixes, weekly manual compaction.
- **10TB (department):** EMR autoscaling (4–32 nodes), per-domain buckets for cost attribution, Airflow on EKS (Celery, ~10 workers), automated 4h compaction, 5-node Trino, GE checkpoints on all Silver.
- **1PB (enterprise):** Databricks + Photon (spot for batch, on-demand for SLA pipelines), z-order on the top 5 filter columns, 20+ node Trino federation with result caching, **dedicated** compaction pool, Nessie for cross-table multi-statement transactions.

**Horizontal knobs that actually move the needle**
- `write.target-file-size-bytes` (~512MB) and `write.distribution-mode=hash` to control file count at write time, reducing compaction load.
- `read.split.target-size` to tune Trino/Spark split sizing against cluster parallelism.
- Per-table MoR/CoW choice (see Q6 in [Interview Notes](#interview-discussion-notes)).

**Organizational**
- Data-mesh topology: each domain owns its Iceberg namespace and its dbt project; the platform owns catalog, compaction, and lineage. See the sibling [data-mesh](../data-mesh/README.md) and [governance](../governance/README.md) patterns.

---

## Cost Considerations

| Cost center | ~Monthly at 1PB | Lever |
|-------------|-----------------|-------|
| S3 storage | $23K | Intelligent-Tiering; Glacier after 90d cold ≈ 70% off that slice |
| S3 API (`GET`/`LIST`) | $4–8K | Fewer, larger files; compaction directly cuts `LIST` cost |
| Databricks batch | $45–80K | Spot (60–70% off), Cluster Policies to cap sizes |
| Databricks streaming | $12–20K | Autoscaling, consolidate low-volume topics |
| Trino | $8–15K | Result cache, auto-suspend idle clusters |
| Glue catalog + transfer | $3–8K | VPC endpoints, same-region, crawler frequency |
| **Total** | **~$95–154K** | 30–40% achievable with FinOps discipline |

Pattern-specific levers:
- **Compaction is a storage-cost lever, not just performance** — fewer files means fewer S3 API calls *and* faster pruning.
- **MoR vs CoW is a compute-cost lever** — CoW on a high-churn table can 10x your write compute via rewrites.
- **Snapshot retention is a storage lever** — 90 days of snapshots on a busy table can hold a meaningful multiple of the live data in stale files; balance against compliance minimums.
- Tag every S3 object (`domain`, `team`, `table`, `tier`) and enforce Trino `query_max_scan_physical_bytes` to stop a single unfiltered dashboard from scanning 1TB. See the sibling [finops](../finops/README.md) pattern.

---

## Operational Considerations

### SLOs

| Pipeline | SLO | Measurement |
|----------|-----|-------------|
| Bronze freshness | < 5 min source→queryable | Debezium lag + Iceberg commit ts |
| Silver MERGE | < 30 min from Bronze | Airflow task duration |
| Gold refresh | < 1h end-to-end | Source commit → Gold visible |
| Trino p99 | < 10s on Gold | Query history API |
| DQ pass rate | > 99.5% rows | GE checkpoint results |

### On-call tiers
- **Tier 1 (auto):** Airflow retries transient failures (3x, exponential backoff).
- **Tier 2 (page):** sustained pipeline failure > 15 min → PagerDuty, 30-min ack SLA.
- **Tier 3 (escalate):** Gold freshness breach > 2h → staff engineer.

### Top runbooks
1. **Bronze lag > 1h:** check Debezium connector status, Kafka consumer group, S3 write errors.
2. **Silver MERGE failing:** schema evolution? `CommitFailedException`? executor OOM?
3. **Trino timeouts:** file count / compaction status / Glue health.
4. **dbt failure:** Silver freshness, model SQL, upstream dependency state.
5. **GE checkpoint fail:** triage quarantine table, assess business impact, notify data owner.

---

## Alternative Designs

| Alternative | When it wins | Why not the default |
|-------------|--------------|---------------------|
| Warehouse-centric (Snowflake/BigQuery as primary) | < 100TB, no native-Spark ML, small DE team, speed-to-value > cost | At 1PB, ~$46/TB-mo storage and severe lock-in; ML can't run Spark against warehouse storage |
| Lambda (separate batch + speed layers) | Legacy Hadoop investment; regulatory need for physically separate real-time and batch | Dual codebases for one set of business logic; perpetual reconciliation toil — the exact thing the lakehouse removes |
| Data virtualization (Trino federation, no copies) | PoC, < 10GB, sources tolerate analytical read load on replicas | OLTP isn't built for analytical scans; one dashboard can full-scan a production Postgres |
| Delta Lake on Databricks (single-engine) | All compute is Databricks, no Trino/Snowflake reader requirement | Multi-engine portability is the whole point here; locks the read tier to one vendor |

For the streaming-first variant of this loop, see the sibling [streaming](../streaming/README.md) and [cdc](../cdc/README.md) patterns; for the serving split, see [real-time-analytics](../real-time-analytics/README.md).

---

## Interview Discussion Notes

How I'd frame this to a CTO: the pitch is **"one copy of the data, ACID, read by every engine."** Lead with the cost and freshness story (kill the second tier and the sync jobs), then prove it's safe with the commit/snapshot model.

**Q1 — Why Iceberg over Delta when your compute is Databricks?** Multi-engine portability. Trino, Snowflake, and EMR all read the same tables with no export. Concrete win: we repartitioned a 200TB events table daily→monthly in ~10 minutes as a metadata op. Apache governance also preserves negotiating leverage with cloud vendors.

**Q2 — Exactly-once writes from Spark Streaming into Iceberg?** Each micro-batch is one atomic snapshot commit; the Spark checkpoint stores the last committed snapshot ID. On driver restart the job resumes from that snapshot — no duplicates, no gaps.

**Q3 — GDPR right-to-erasure on append-only Bronze?** `DELETE FROM bronze.events WHERE user_id = ?` in V2 MoR writes a position-delete file (no base rewrite); a scheduled compaction physically removes the rows; `expire_snapshots` drops the old snapshots after retention; log the erasure to a compliance audit table.

**Q4 — Unfiltered 10TB query from a BI user?** Layered defense: Trino `query_max_scan_physical_bytes` rejects >1TB scans with a clear error; date partitioning prunes naturally; z-order min/max stats skip 90%+ of files on selective predicates; Trino resource groups cap BI at 50% so it can't starve ETL.

**Q5 — Upstream schema changes without warning?** Schema Registry blocks `BACKWARD_TRANSITIVE`-incompatible publishes; Silver uses explicit column selection so new columns are ignored until promoted; quarantine + PagerDuty surfaces anything that slips through within 30 minutes.

**Q6 — MoR vs CoW per table?** Pure read/write economics. MoR: cheap writes (append delete files), costlier reads (merge base+deletes). CoW: costly writes (rewrite files), cheap reads. Heuristic: if `reads_per_day / writes_per_day > 100`, CoW (our Gold BI tables); otherwise MoR (high-churn Silver CDC), with compaction on a tight schedule.
