# File Sizing

Right-sizing the physical files a Spark job writes — and the files it reads — so that planning, task scheduling, and object-store I/O stay cheap as a table ages.

## Problem

The pathology shows up at both ends of the size distribution, and they have opposite cures, so you have to diagnose which one you have.

**Too many small files (the common case).** A streaming sink or a high-frequency `MERGE` writes a few thousand rows per micro-batch. Each commit drops a fresh set of Parquet files into the table. After a few weeks you have a partition holding 40,000 files averaging 600 KB. The symptoms an engineer actually sees:

- A read query spends *minutes* in the driver before a single task launches. In the Spark UI the job sits with 0 active tasks while the driver enumerates files. On S3 this is thousands of serial `ListObjectsV2` + `HeadObject` calls.
- The scan stage launches 40,000 tasks for 24 GB of data. Median task runtime is 80 ms; task *scheduling and deserialization* overhead dominates wall-clock. The Summary Metrics table shows "Scheduler Delay" and "Task Deserialization Time" rivaling "Executor Compute Time."
- Iceberg/Delta planning itself slows: the manifest list grows, and `SELECT count(*)` that should be metadata-only starts touching hundreds of manifest files.

**Too few, too large files (the over-correction).** Someone runs `coalesce(1)` or sets the target output size to 2 GB to "fix" small files. Now a single Parquet file is 1.9 GB. On read, Spark splits it into 128 MB input partitions fine — but on *write*, that one task holds the entire file's row groups in memory and you get `ExecutorLostFailure` / `Container killed by YARN for exceeding memory limits`. Predicate pushdown also degrades: a 2 GB file with one row group means a point lookup reads the whole thing.

## Root cause

Spark's read path turns files into tasks. `FileSourceScanExec` groups files into input partitions of `spark.sql.files.maxPartitionBytes` (default 128 MB), but two penalties dodge that grouping:

1. **`openCostInBytes`.** Each file carries a fixed open cost (`spark.sql.files.openCostInBytes`, default 4 MB) added to its real size during bin-packing. A 600 KB file is *accounted as ~4.6 MB*, so tiny files inflate partition count and you still pay a per-file open. The cost is real: every file is an object-store GET with TLS handshake + range request, ~20–60 ms of latency that no amount of CPU hides.
2. **Driver-side listing and planning.** Before AQE or Catalyst ever run, the driver builds the file index. For Hive-style tables this is recursive listing; for Iceberg/Delta it's reading the manifest/transaction log. Both scale with file count, and this work is *serial on the driver* — it is not the parallel part of the job.

Small files are a write-side artifact. Spark writes one file per output partition per task that holds data. A shuffle producing 200 partitions (`spark.sql.shuffle.partitions` default) writing to a 50-way partitioned table can emit 200 × 50 = 10,000 files in a single run, most of them tiny. AQE's coalesce-partitions feature (see [aqe](../aqe/README.md)) shrinks the shuffle side but does **not** know your write fan-out across partition columns — that's the gap people miss.

The engine mechanics here connect to physical planning and the Tungsten write path; for the Catalyst/AQE side see [data-engineering-playbook → AQE](../../../data-engineering-playbook/spark-internals/aqe/README.md) and the [Iceberg chapter](../../../data-engineering-playbook/lakehouse/iceberg/README.md) for manifest/metadata mechanics.

## Detection

Quantify before you touch anything. Guessing the wrong direction makes it worse.

**Table-level file stats (Iceberg):**

```sql
-- Average file size and count per partition
SELECT partition,
       file_count,
       total_size / file_count / 1024 / 1024 AS avg_mb
FROM my_db.events.partitions
ORDER BY avg_mb ASC;     -- smallest-file partitions first

-- Whole-table view
SELECT count(*) AS files,
       sum(file_size_in_bytes) / 1024 / 1024 / 1024 AS gb,
       avg(file_size_in_bytes) / 1024 / 1024 AS avg_mb
FROM my_db.events.files;
```

**Delta:**

```sql
DESCRIBE DETAIL my_db.events;   -- numFiles, sizeInBytes → divide for avg
```

**In the Spark UI / event log:**

- **Stages tab → scan stage:** task count wildly exceeds `ceil(input_bytes / 128MB)`. 40k tasks for 24 GB means small files, not big data.
- **Summary Metrics:** "Scheduler Delay" + "Task Deserialization Time" are a large fraction of task time. Healthy scans put >80% in "Executor Compute Time."
- **SQL tab → physical plan:** `FileScan parquet ... ReadSchema:` node — hover for `number of files read` and `metadata time`. Multi-minute `metadata time` is the driver listing.
- **Driver log:** a long gap between job submission and `Starting task 0.0` is listing/planning latency. On S3 enable `org.apache.hadoop.fs.s3a` at DEBUG once to count the LIST calls.

A quick rule: if `avg_mb < 32` you have a small-file problem; if `avg_mb > 512` and writers OOM, you've over-coalesced.

## Optimization

Two fixes: control the size at *write* time, and clean up *historical* fragmentation with compaction.

**1. Write-time sizing.** Don't `coalesce(1)`. Repartition by the table's partition columns so each output partition lands in one (or few) right-sized files, and let the table format target a size.

```python
# Aim ~256 MB files. Estimate target partition count from data volume.
target_bytes = 256 * 1024 * 1024
est_bytes    = 24 * 1024**3            # measured input size
n            = max(1, est_bytes // target_bytes)

(df.repartition(int(n), "event_date")  # align to table partitioning
   .sortWithinPartitions("event_date", "user_id")  # better compression + pushdown
   .write.format("iceberg").mode("append").save("my_db.events"))
```

For Iceberg, set the target so the engine bin-packs on write:

```sql
ALTER TABLE my_db.events SET TBLPROPERTIES (
  'write.target-file-size-bytes' = '268435456',   -- 256 MB
  'write.distribution-mode'      = 'hash',         -- shuffle by partition before write
  'commit.manifest.target-size-bytes' = '8388608' -- keep manifests tidy too
);
```

For Delta, enable Optimized Writes / Auto Compaction so small commits get coalesced behind the scenes:

```sql
ALTER TABLE my_db.events SET TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
);
```

**2. Compaction of existing files.** Run a maintenance job — see the sibling [compaction](../compaction/README.md) topic for scheduling and isolation.

```sql
-- Iceberg: rewrite small files into 256 MB targets, only where it pays off
CALL my_catalog.system.rewrite_data_files(
  table       => 'my_db.events',
  strategy    => 'binpack',
  options     => map(
    'target-file-size-bytes', '268435456',
    'min-input-files',        '20',      -- skip partitions already healthy
    'partial-progress.enabled','true'    -- commit in batches, survivable
  )
);

-- Delta
OPTIMIZE my_db.events WHERE event_date >= '2026-06-01';
```

**Read-side tuning** when you can't fix the writer immediately:

```properties
spark.sql.files.maxPartitionBytes=134217728   # 128 MB input splits
spark.sql.files.openCostInBytes=4194304        # raise to pack more tiny files/task
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
```

## Benchmark (representative)

A daily read over a 50-partition Iceberg events table, ~24 GB logical, before/after a `binpack` rewrite from ~40k files (600 KB avg) to ~96 files (256 MB avg). Spark 3.5, EMR 7.x, 20× r6g.2xlarge executors, S3.

| Metric | Before (40k small files) | After (256 MB files) | Notes |
|--------|--------------------------|----------------------|-------|
| Driver planning / listing | 4 min 10 s | 6 s | S3 LIST + manifest read |
| Scan tasks launched | 41,200 | 192 | `ceil(bytes/128MB)` after fix |
| Scan stage duration | 9 min | 38 s | scheduler overhead gone |
| Median task time | 80 ms | 1.9 s | real compute, not open cost |
| Scheduler delay share | ~55% | ~4% | from Summary Metrics |
| S3 GET requests (scan) | ~41k | ~200 | request cost ~$0.0004/1k |
| Read cost per run | ~$3.10 cluster + req | ~$0.35 | excludes one-time rewrite |

Assumptions: rewrite is a separate amortized job (~7 min, run nightly), so its cost is paid once and shared across all downstream readers. Numbers are illustrative of the shape, not a guarantee — your open-cost ratio and partition skew move them.

## Tradeoffs

- **Compaction is not free.** A rewrite reads and re-writes the whole partition — it is a full I/O pass plus a metadata commit. Schedule it off-peak and gate it with `min-input-files` so you never rewrite already-healthy data.
- **Write-time `repartition` adds a shuffle.** You trade a shuffle on the write job for cheap reads forever after. Usually correct, but a low-latency streaming sink may not tolerate the added shuffle latency — there, prefer async compaction over write-time repartition.
- **Concurrency conflicts.** Compaction rewrites files that a concurrent `MERGE`/`DELETE` may also touch. Iceberg `rewrite_data_files` with `partial-progress.enabled=true` reduces blast radius; serialize against heavy DML windows.
- **Over-large targets reintroduce write OOM and kill pushdown.** Don't chase 1 GB+ files to minimize count. 128–256 MB is the sweet spot for Parquet row-group + S3 range reads.
- **Revert path:** file sizing changes are physical, not logical — data is unchanged. To revert, stop the compaction schedule and roll back the table property. Iceberg keeps the pre-rewrite snapshot, so `rollback_to_snapshot` undoes a bad compaction commit cleanly; let expiry GC the orphaned files.

## Production guidance

- **Roll out per-table, smallest-partition-first.** Run the detection query, sort by `avg_mb` ascending, and compact only partitions below threshold. Don't run a fleet-wide `OPTIMIZE` with no `WHERE`.
- **Monitor the regression that matters:** alert on `avg_file_size_mb` per table dropping below 32 MB and on driver planning time exceeding a budget (e.g. >30 s). Both are leading indicators that a writer changed behavior — a new micro-batch interval, a fan-out partition column, a disabled auto-compact flag.
- **Capture before/after event logs.** Keep the Spark event log for the scan stage so the task-count and scheduler-delay deltas are auditable, not anecdotal.
- **Snapshot/manifest hygiene travels with file sizing.** Schedule `expire_snapshots` and `rewrite_manifests` alongside data compaction; otherwise metadata fragmentation re-creates the slow-planning symptom even after data files are healthy.
- **Streaming sinks need async, not bigger triggers.** Resist widening the trigger interval to make bigger files — that hurts freshness. Keep small commits and run a separate compaction job; that decouples latency from layout.

## Code example

A guarded maintenance job: measure, decide, compact only what's broken, verify.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("file-sizing-maintenance").getOrCreate()

TABLE       = "my_catalog.my_db.events"
TARGET_MB   = 256
SMALL_MB    = 32          # below this, a partition is "fragmented"
TARGET_BYTES = TARGET_MB * 1024 * 1024

# 1. Find fragmented partitions from Iceberg metadata
frag = spark.sql(f"""
    SELECT partition,
           file_count,
           total_size / file_count / 1048576.0 AS avg_mb
    FROM   {TABLE}.partitions
    WHERE  file_count > 20
      AND  (total_size / file_count / 1048576.0) < {SMALL_MB}
""")

partitions = [r["partition"] for r in frag.collect()]
print(f"{len(partitions)} fragmented partitions to compact")

# 2. Compact, committing incrementally so a failure is survivable
if partitions:
    spark.sql(f"""
        CALL my_catalog.system.rewrite_data_files(
          table    => '{TABLE.split(".", 1)[1]}',
          strategy => 'binpack',
          options  => map(
            'target-file-size-bytes', '{TARGET_BYTES}',
            'min-input-files',         '20',
            'partial-progress.enabled','true',
            'max-concurrent-file-group-rewrites','4'
          )
        )
    """)

# 3. Tidy metadata so planning stays fast
spark.sql(f"CALL my_catalog.system.rewrite_manifests('{TABLE.split('.', 1)[1]}')")
spark.sql(f"""
    CALL my_catalog.system.expire_snapshots(
      table          => '{TABLE.split(".", 1)[1]}',
      older_than     => TIMESTAMP '2026-06-11 00:00:00',
      retain_last    => 5
    )
""")

# 4. Verify the fix landed
after = spark.sql(f"""
    SELECT count(*) files,
           round(avg(file_size_in_bytes)/1048576.0, 1) avg_mb
    FROM   {TABLE}.files
""").first()
print(f"post-compaction: {after['files']} files, {after['avg_mb']} MB avg")
assert after["avg_mb"] >= SMALL_MB, "compaction did not reach target size"
```

Related: [compaction](../compaction/README.md) · [partitioning](../partitioning/README.md) · [aqe](../aqe/README.md) · [shuffle-optimization](../shuffle-optimization/README.md)
