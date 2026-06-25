# Compaction

> Rewriting a swarm of small data files into a small number of right-sized files so query planning and scan throughput stop degrading as a table ages.

## Problem

A streaming or micro-batch writer that commits every few minutes leaves behind tens of thousands of small Parquet files. By month three, a daily-partitioned table might hold 4,200 files per partition averaging 3 MB each, against a target of ~128 MB. The query path degrades in two distinct places:

- **Driver-side planning blows up.** In the Spark UI, the job sits in "Scheduling" / job-submission with no tasks running. The SQL tab shows the `Scan parquet` node with `number of files read: 1,840,000` and a planning time of 90+ seconds *before the first task launches*. For Iceberg/Delta tables the manifest/log read dominates: `metadata file read` and `data file listing` eat the whole prelude.
- **Executor-side scan is starved.** Once tasks run, each task opens a 3 MB file, pays the Parquet footer read + decompression dictionary setup, and exits. Task time is 200–400 ms of which 80% is file-open overhead, not row decoding. The Stages page shows thousands of tiny tasks with `Input Size` of a few MB and a long tail from S3 `GET`/`LIST` throttling (HTTP 503 `SlowDown` in executor logs).

The smell across both: wall-clock time grows roughly linearly with *file count*, not with *bytes scanned*. Adding more executors does not help, because the bottleneck is per-file fixed cost and object-store request rate, not CPU.

## Root cause

Append-only commit semantics. Every writer commit produces at least one new file per partition it touches; nothing in the write path ever merges them. This is intrinsic to immutable file formats — Iceberg is a copy-on-write pointer swap over an immutable file tree, so a writer can only *add* data files and *rewrite* manifests; it never edits a file in place (see [Apache Iceberg](../../../data-engineering-playbook/lakehouse/iceberg/README.md)).

Engine-level, the cost lives in two layers:

1. **Catalyst planning.** `FileSourceScanExec` enumerates every file matching the pruned partitions and builds a `FilePartition` list. With millions of files this is single-threaded driver work that happens before any executor is asked to do anything. AQE cannot help here — Adaptive Query Execution only re-plans *after* the first stage produces shuffle statistics, and planning is upstream of that (see [AQE](../aqe/README.md) and [Catalyst](../../../data-engineering-playbook/spark-internals/catalyst/README.md)).
2. **Scan task economics.** Tungsten's vectorized Parquet reader (`spark.sql.parquet.enableVectorizedReader=true`) amortizes columnar decode over a row batch of 4,096 rows. A 3 MB file may hold only a few batches, so the fixed cost of footer parse + column-chunk seek dominates the variable decode cost. `spark.sql.files.maxPartitionBytes` (default 128 MB) packs *contiguous* small files into one task via the `OpenCostInBytes` heuristic, which softens but does not eliminate the per-file footer reads.

Compaction does not change query logic — it changes the physical layout the planner sees, so both the planning enumeration and the per-task fixed cost collapse.

## Detection

| Signal | Where | What you see |
|---|---|---|
| Planning time | Spark UI → SQL/DataFrame tab → query detail | Long gap between submit and first task; `Scan` node shows huge `number of files read` |
| File count per partition | Iceberg `files` metadata table / Delta `DESCRIBE DETAIL` | `numFiles` high, `sizeInBytes / numFiles` ≪ 128 MB |
| Tiny tasks | Stages page | Thousands of tasks, `Input Size/Records` a few MB, median task < 500 ms |
| S3 throttling | Executor stderr | `AmazonS3Exception: Please reduce your request rate (503 SlowDown)` |
| Listing cost | Driver logs | `Listing leaf files and directories for N paths` taking tens of seconds |

Iceberg gives you the cleanest read on this — query the metadata table directly:

```sql
-- Files smaller than 32 MB per partition: the compaction backlog
SELECT partition,
       count(*)                         AS file_count,
       cast(avg(file_size_in_bytes)/1048576 AS int) AS avg_mb,
       sum(record_count)                AS rows
FROM db.events.files
WHERE file_size_in_bytes < 32 * 1024 * 1024
GROUP BY partition
ORDER BY file_count DESC
LIMIT 25;
```

For Delta, `DESCRIBE DETAIL db.events` reports `numFiles` and `sizeInBytes`; divide them. A healthy table sits near the target file size; a fragmented one is an order of magnitude below.

## Optimization

Run a managed rewrite. Do not hand-roll `df.repartition().write` over the whole table — you will lose snapshot isolation and double-write storage. Use the table format's compaction action so the rewrite commits atomically and old snapshots remain readable.

**Iceberg** (Spark 3.5, Iceberg 1.5+) — `rewrite_data_files` with bin-packing:

```sql
CALL catalog.system.rewrite_data_files(
  table          => 'db.events',
  strategy       => 'binpack',
  options        => map(
    'target-file-size-bytes', '536870912',   -- 512 MB target
    'min-file-size-bytes',    '134217728',    -- only touch files < 128 MB
    'max-concurrent-file-group-rewrites', '8',
    'partial-progress.enabled', 'true',       -- commit per group, survivable
    'rewrite-job-order',      'bytes-asc'
  ),
  where          => "event_date >= '2026-06-01'"  -- bound the blast radius
);
```

For tables with selective predicates, `strategy => 'sort'` (or `zorder`) co-locates rows on the filter columns so file pruning skips more data on read — pair with [partitioning](../partitioning/README.md) and [file-sizing](../file-sizing/README.md) decisions.

**Delta Lake** (OSS 3.x):

```sql
OPTIMIZE db.events WHERE event_date >= '2026-06-01';
-- co-locate for selective reads:
OPTIMIZE db.events ZORDER BY (customer_id);
```

Spark-side knobs that govern the rewrite job itself:

```properties
spark.sql.shuffle.partitions=auto              # let AQE coalesce; avoid 200 default on huge rewrites
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.files.maxPartitionBytes=536870912    # match read-side packing to target
spark.sql.parquet.compression.codec=zstd       # better ratio than snappy for cold data
```

Then retire the orphaned files so storage and snapshot metadata actually shrink:

```sql
CALL catalog.system.expire_snapshots('db.events', TIMESTAMP '2026-06-10 00:00:00', 50);
CALL catalog.system.remove_orphan_files('db.events');
-- Delta equivalent:
-- VACUUM db.events RETAIN 168 HOURS;
```

## Benchmark (representative)

Daily-partitioned events table, ~1.2 TB, one partition holding 4,200 files at ~3 MB. Read workload is a single-partition aggregation. EMR 7.x, `r6g.4xlarge` executors, S3 source. Numbers are representative of the pattern, not a published result.

| Metric | Before (fragmented) | After (512 MB binpack) | Notes |
|---|---|---|---|
| Files in partition | 4,200 | 24 | 1.2 TB / 512 MB |
| Query planning time | 92 s | 3 s | Driver-side `FileSourceScanExec` enumeration |
| Scan stage duration | 42 min | 11 min | Fewer, fatter tasks; no S3 503 backoff |
| Tasks in scan stage | 4,200 | 24 | Per-file fixed cost eliminated |
| Median task time | 310 ms | 38 s | Real decode work, not file-open overhead |
| S3 GET requests | ~4.2 M | ~25 K | Directly lowers request-tier cost |
| Read job cost (est.) | $6.40 | $1.70 | Mostly fewer executor-minutes + S3 requests |

The compaction job itself is the cost you pay back: rewriting that partition was ~7 min of cluster time and a one-time S3 write of 1.2 TB. Amortized over hundreds of downstream reads per day, it pays for itself within hours.

## Tradeoffs

- **Write amplification.** Compaction reads and rewrites the whole file group. For a 1.2 TB partition that is 1.2 TB of S3 `PUT` traffic and the matching compute. Bound it with `where` clauses and `min-file-size-bytes` so you never rewrite files that are already at target.
- **Snapshot/version bloat.** Every rewrite creates a new snapshot (Iceberg) or version (Delta). Without `expire_snapshots` / `VACUUM`, metadata grows and time-travel storage costs balloon. Compaction and expiry are a pair, not separate chores.
- **Writer contention.** A naive full-table rewrite competes with the streaming writer for the same partitions and can lose a commit (`CommitFailedException` / concurrent-modification). `partial-progress.enabled=true` plus partition-scoped `where` keeps groups small and retryable.
- **Driver memory on huge rewrites.** Planning a rewrite of millions of files still enumerates them on the driver. Scope the job; do not `rewrite_data_files` an unfiltered 50 TB table in one call.

**Revert path:** compaction is non-destructive until expiry. If a rewrite regresses reads or corrupts layout assumptions, `ROLLBACK` (Iceberg `rollback_to_snapshot` / Delta `RESTORE VERSION AS OF`) to the pre-compaction snapshot before you run expiry. Once snapshots are expired, the old small files are gone — so always rollback *before* expiring.

## Production guidance

- **Schedule, don't trigger inline.** Run compaction as a separate Airflow/EMR step on its own right-sized cluster, decoupled from the streaming writer. Compacting inside the ingest job couples two very different resource profiles and makes both harder to tune.
- **Compact incrementally.** Target only recent, hot partitions where new small files land; cold partitions are already compacted and rewriting them is pure waste. A daily job with `where event_date >= current_date - 2` keeps the backlog flat.
- **Gate expiry behind a retention SLA.** Keep enough snapshots to cover your time-travel and audit window (commonly 7 days) before `expire_snapshots`. Expiring too aggressively breaks consumers reading a slightly older snapshot.
- **Monitor the regression directly.** Alert on `avg(file_size)` per partition and file-count-per-partition from the Iceberg `files` metadata table, not just job duration. File count creeping back up is the leading indicator; query slowdown is the lagging one.
- **Fleet view.** Across many tables, prioritize compaction by *read volume × fragmentation*, not fragmentation alone. A heavily fragmented table nobody reads is cheaper to leave alone than a moderately fragmented table on every dashboard's critical path. This ties into [file-sizing](../file-sizing/README.md) and cost attribution at fleet scale.

## Code example

A bounded, partition-aware compaction job that compacts only fragmented recent partitions, then expires safely. Designed to be idempotent and survivable under a concurrent writer.

```python
from datetime import date, timedelta
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("events-compaction")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.files.maxPartitionBytes", str(512 * 1024 * 1024))
    .config("spark.sql.parquet.compression.codec", "zstd")
    .getOrCreate()
)

TABLE = "catalog.db.events"
TARGET_BYTES = 512 * 1024 * 1024     # 512 MB
MIN_BYTES = 128 * 1024 * 1024        # leave files already >= 128 MB alone
LOOKBACK_DAYS = 3
FRAGMENT_THRESHOLD = 200             # min small-file count to bother compacting

cutoff = (date.today() - timedelta(days=LOOKBACK_DAYS)).isoformat()

# 1. Find partitions actually worth compacting (read-side cost driver).
backlog = spark.sql(f"""
    SELECT partition.event_date AS event_date, count(*) AS small_files
    FROM {TABLE}.files
    WHERE file_size_in_bytes < {MIN_BYTES}
      AND partition.event_date >= DATE '{cutoff}'
    GROUP BY partition.event_date
    HAVING count(*) >= {FRAGMENT_THRESHOLD}
""").collect()

for row in backlog:
    d = row["event_date"]
    print(f"compacting {d}: {row['small_files']} small files")
    spark.sql(f"""
        CALL catalog.system.rewrite_data_files(
            table   => 'db.events',
            strategy=> 'binpack',
            options => map(
                'target-file-size-bytes', '{TARGET_BYTES}',
                'min-file-size-bytes',    '{MIN_BYTES}',
                'partial-progress.enabled', 'true',
                'max-concurrent-file-group-rewrites', '8'
            ),
            where   => "event_date = DATE '{d}'"
        )
    """)

# 2. Expire only after compaction succeeds, honoring a 7-day retention SLA.
expire_before = (date.today() - timedelta(days=7)).isoformat()
spark.sql(f"""
    CALL catalog.system.expire_snapshots(
        table => 'db.events',
        older_than => TIMESTAMP '{expire_before} 00:00:00',
        retain_last => 50
    )
""")
spark.sql("CALL catalog.system.remove_orphan_files(table => 'db.events')")
```

```sql
-- Post-run verification: every recent partition should now be near target.
SELECT partition.event_date,
       count(*)                                       AS file_count,
       cast(avg(file_size_in_bytes) / 1048576 AS int) AS avg_mb
FROM catalog.db.events.files
WHERE partition.event_date >= current_date - INTERVAL 3 DAYS
GROUP BY partition.event_date
ORDER BY partition.event_date;
```

Related: [file-sizing](../file-sizing/README.md) (choosing the target), [partitioning](../partitioning/README.md) (avoiding tiny partitions that force fragmentation), [AQE](../aqe/README.md) (coalescing the rewrite shuffle).
