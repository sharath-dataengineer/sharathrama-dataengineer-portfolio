# Partitioning

Physical data layout that lets Spark skip the bytes it doesn't need — and the layout that, done wrong, turns a 4-minute read into a 70-minute one or buries the driver under a million file listings.

This doc covers **storage partitioning** (directory layout on disk via `partitionBy`, plus Iceberg hidden partitioning and Z-order/clustering). Shuffle partitioning (`spark.sql.shuffle.partitions`, repartition fan-out) lives in [shuffle-optimization](../shuffle-optimization/README.md) — they are different mechanisms and conflating them is the most common partitioning mistake I see in design reviews.

## Problem

Three distinct pathologies, each with a recognizable Spark UI signature.

**1. Pruning never fires.** A 14 TB clickstream fact table is partitioned by `dt = ingest_date` (the date the loader ran). Every analyst query filters on `event_date` (business date), and because late events arrive up to 72h late, `event_date` is smeared across every `ingest_date` directory. The SQL tab FileScan node shows `PartitionFilters: []` and `number of files read: 51,204` on a query that asked for one day. Wall clock: 66 min, almost all of it scan.

**2. Small files swamp the driver.** A Structured Streaming job triggers every 30s and writes `partitionBy(event_date, event_hour)` with the default 200 shuffle partitions. Each micro-batch drops up to 200 files of 0.5–3 MB. After 21 days the table holds ~6.1M files. Query planning alone takes 4–8 minutes before a single task launches; the driver log shows long `Listing leaf files` / `InMemoryFileIndex` pauses and the executors sit idle. On S3 the `LIST` + per-file Parquet footer reads dominate; actual data movement is a rounding error.

**3. Write-side partition skew (and the OOM that follows).** `partitionBy(country_code)` where 82% of rows are `US`. The final write stage has one task that processes 9 GB while its peers handle <200 MB. In the Stages tab the max task duration is 40–60× the median, GC time on that task spikes, and eventually it dies with `java.lang.OutOfMemoryError: Java heap space` or a container `Killed by YARN for exceeding memory limits`.

## Root cause

**Pruning is a Catalyst planning-time decision, not a runtime one.** During logical planning, the optimizer's `PartitionPruning` / `PruneFileSourcePartitions` rules walk the filter predicates and match them against the table's partition schema. A predicate prunes only if it is a deterministic comparison directly on a partition column. Three things silently disable it:

- A function wraps the partition column: `WHERE date_trunc('month', event_date) = '2024-03-01'` is opaque to the matcher. Rewrite to a range: `WHERE event_date BETWEEN '2024-03-01' AND '2024-03-31'`.
- An implicit cast: a `string` partition column compared to a `date` literal forces `cast(event_date as date)`, which is not a partition predicate.
- The predicate is on a column that merely *correlates* with the partition column (the `event_date` vs `ingest_date` case). Catalyst can't reason about correlations — it sees no partition predicate and scans everything.

The deeper mechanics — how the Catalyst rule set rewrites scans and where Tungsten's vectorized Parquet reader takes over — are in the playbook's [Catalyst chapter](../../../data-engineering-playbook/spark-internals/catalyst/README.md) and [partitioning chapter](../../../data-engineering-playbook/spark-internals/partitioning/README.md).

**Small files are a planning + I/O tax, not a storage tax.** Spark builds an `InMemoryFileIndex` (or reads Delta/Iceberg metadata) at plan time. Each file is one `AddFile` entry to parse and one Parquet footer to open. `spark.sql.files.maxPartitionBytes` (default 128 MB) and `openCostInBytes` (default 4 MB) try to coalesce tiny files into combined splits, but you still pay one footer read and one metadata row per file. At millions of files the cost is linear and lands on the driver.

**Write skew is shuffle skew in disguise.** `partitionBy` on a column forces a write-side repartition by that column; the hash of `US` always lands on one reducer, so one task gets all US rows. This is the same skew mechanism covered in [skew-handling](../skew-handling/README.md) — the fix space overlaps. AQE skew-join splitting does *not* help here because there is no join; it's a write shuffle.

```mermaid
flowchart TD
    Q["Query WHERE event_date = '2024-03-15'"] --> C{Catalyst: predicate<br/>directly on a<br/>partition column?}
    C -->|"Yes — bare comparison"| P[PruneFileSourcePartitions<br/>list 1 dir only]
    C -->|"No — wrapped in fn / cast /<br/>correlated column"| F[PartitionFilters: []<br/>list every dir]
    P --> G[210 files, 27 GB scanned]
    F --> H[51,204 files, 14 TB scanned]
```

## Detection

| Signal | Where | What it means |
|---|---|---|
| `PartitionFilters: [isnotnull(event_date), (event_date = ...)]` | SQL tab → FileScan node | Pruning active — good |
| `PartitionFilters: []` with a date filter in the query | SQL tab → FileScan node | Pruning failed — wrong column, cast, or function |
| `number of files read` ≫ expected | FileScan node metrics | Small-files problem |
| Long gap between submit and first task; `Listing leaf files in N paths` | Driver stderr | File-listing bottleneck at plan time |
| Max task time ≫ median in the write stage | Stages tab → Summary Metrics | Write-side partition skew |
| `scan parquet` time ≫ shuffle/exchange time | SQL tab DAG | I/O bound — missing pruning or small files |

Programmatic checks I keep in every pipeline's smoke-test suite:

```python
def assert_pruning(spark, table: str, predicate: str) -> None:
    """Fail loudly if a known-hot query stops pruning (e.g. someone changed the partition col)."""
    plan = spark.sql(f"SELECT * FROM {table} WHERE {predicate}") \
                ._jdf.queryExecution().executedPlan().toString()
    pf = next((l for l in plan.splitlines() if "PartitionFilters:" in l), "")
    if "PartitionFilters: []" in pf or not pf:
        raise AssertionError(f"NO PRUNING for `{predicate}` on {table}. Plan line: {pf.strip()}")


def file_health(spark, delta_path: str) -> None:
    from delta.tables import DeltaTable
    d = DeltaTable.forPath(spark, delta_path).detail().collect()[0]
    avg_mb = (d["sizeInBytes"] / d["numFiles"]) / 1e6 if d["numFiles"] else 0
    print(f"{delta_path}: {d['numFiles']:,} files, avg {avg_mb:.0f} MB")
    if avg_mb < 32:
        print("  -> compact: OPTIMIZE (or auto-compaction)")
```

For Iceberg, the partition and file picture is a metadata query, not a guess:

```sql
-- file-size distribution per partition; flags small-file partitions and skew
SELECT partition, file_count, record_count,
       total_size / 1024 / 1024 / file_count AS avg_file_mb
FROM db.events.partitions
ORDER BY total_size DESC;
```

## Optimization

**Choose the column queries actually filter on.** The partition column is a join between physical layout and the dominant `WHERE` clause. Partition by the *business* date derived from the event timestamp, not the load date.

```python
import pyspark.sql.functions as F

(events
   .withColumn("event_date", F.to_date("event_ts"))   # business date, not ingest date
   .write.format("delta").mode("append")
   .partitionBy("event_date")                          # one query predicate, one layout
   .save(path))
```

**Cap partition cardinality.** Keep partition count per table in the low thousands and per-partition file count under ~a few hundred. Never partition by a high-cardinality column (`user_id`, `session_id`) — that mints one directory per value. For sub-partition selectivity on those columns use clustering instead of more directories:

- Delta: `OPTIMIZE tbl ZORDER BY (customer_id, product_id)` (effective up to ~3–4 columns; beyond that the Z-curve interleaving dilutes skipping).
- Iceberg: hidden partitioning + sort order, e.g. `PARTITIONED BY (days(event_ts))` so the table partitions on a transform of the timestamp and queries filtering raw `event_ts` still prune — no separate `event_date` column to keep in sync.

**Fix small files with compaction + sane write fan-out.** Two levers: turn on auto-compaction so writers self-heal, and control the output file count at write time.

```python
# Delta auto-compaction + optimized writes (Databricks / OSS Delta 3.x)
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

# Explicit control: size the write so files land ~256 MB
target_mb, data_gb = 256, 120.0
n = max(int(data_gb * 1024 / target_mb * 1.2), 1)
(df.repartition(n, "event_date")
   .write.format("delta").mode("append")
   .option("maxRecordsPerFile", 2_000_000)
   .partitionBy("event_date").save(path))
```

Scheduled maintenance, run after the nightly load:

```sql
OPTIMIZE events WHERE event_date >= current_date() - INTERVAL 3 DAYS
  ZORDER BY (customer_id);
VACUUM events RETAIN 168 HOURS;        -- keep 7d for time travel / replay
ANALYZE TABLE events COMPUTE STATISTICS FOR ALL COLUMNS;
```

**Kill write skew at the write boundary.** Salt the over-represented key or repartition by a higher-cardinality combination so no single reducer owns `US` alone:

```python
import pyspark.sql.functions as F
(df.withColumn("_salt", (F.rand() * 16).cast("int"))
   .repartition("country_code", "_salt")   # 16 reducers share US instead of 1
   .drop("_salt")
   .write.format("delta").partitionBy("country_code").mode("overwrite").save(path))
```

**Use dynamic/replaceWhere overwrite for incremental loads** so a re-run rewrites only the touched partitions instead of the whole table:

```python
(df.write.format("delta").mode("overwrite")
   .option("replaceWhere", "event_date >= '2024-03-14'")
   .partitionBy("event_date").save(path))
```

Relevant config keys:

| Key | Default | Set to | Why |
|---|---|---|---|
| `spark.sql.files.maxPartitionBytes` | 128 MB | 128–256 MB | Split size for reads; raise to cut task count on big files |
| `spark.sql.files.openCostInBytes` | 4 MB | 4–8 MB | How aggressively tiny files coalesce into one task |
| `spark.databricks.delta.optimizeWrite.enabled` | false | true | Writers emit right-sized files, fewer post-hoc OPTIMIZE runs |
| `spark.databricks.delta.autoCompact.enabled` | false | true | Auto-compacts after writes; controls streaming small files |
| `spark.sql.sources.partitionOverwriteMode` | static | dynamic | Overwrite only present partitions on incremental loads |
| `spark.sql.adaptive.enabled` | true (3.2+) | true | AQE coalesces shuffle partitions; orthogonal to storage layout but reduces accidental small output files |

## Benchmark (representative)

Workload: 14 TB Delta fact table, single-day aggregation query, Databricks DBR 14.3 (Spark 3.5), 40× `r5.4xlarge` executors, data on S3. Numbers are from one run; treat as directional, not a published benchmark.

| Configuration | Bytes scanned | Files read | Plan/listing | Stage runtime | Est. $/query |
|---|---|---|---|---|---|
| Unpartitioned | 14 TB | 51,204 | ~3 s | 66 min | ~$11.40 |
| Partitioned by wrong col (`ingest_date`) | 14 TB | 50,900 | 14 s | 64 min | ~$11.10 |
| Partitioned by `event_date` | 27 GB | 210 | 0.3 s | 4.2 min | ~$0.73 |
| `event_date` + OPTIMIZE (256 MB files) | 27 GB | 108 | 0.1 s | 3.8 min | ~$0.66 |
| `event_date` + OPTIMIZE + ZORDER(customer_id) | 18 GB | 72 | 0.1 s | 2.6 min | ~$0.45 |

Assumptions: $ derived from on-demand `r5.4xlarge` + DBU at the stage's executor-seconds; ZORDER row counts assume the query also filters `customer_id`. The wrong-column row is the load-bearing lesson: partitioning that doesn't match the predicate buys you nothing.

## Tradeoffs

| Choice | Buys | Costs | Revert |
|---|---|---|---|
| More partition columns / finer grain | Tighter pruning for multi-predicate queries | Directory explosion, small files, slow planning | Reduce levels; rewrite via `INSERT OVERWRITE` into a coarser layout |
| Larger target file size (512 MB+) | Fewer files, faster planning | Less read parallelism; a skewed big file can't split below row-group granularity | Lower `maxRecordsPerFile`; re-OPTIMIZE |
| ZORDER / clustering | 30–60% extra skipping on filtered columns | OPTIMIZE compute cost; only helps columns in the predicate; re-runs on every load | Drop the ZORDER clause; data stays valid |
| Salting write skew | Even write tasks, no OOM | More output files per partition; adds a shuffle | Remove salt column |
| Dynamic partition overwrite | Cheap incremental re-runs | Must know affected partitions; risk of partial overwrite if `replaceWhere` is wrong | `mode("overwrite")` full rewrite |

Changing a partition column is **not** an in-place operation — it's a full rewrite of the table. Budget for a backfill window and dual-write/validation before cutover.

## Production guidance

- **Treat the partition column as a contract.** Pin `assert_pruning()` against the top 3–5 production query patterns in CI. The failure mode is silent: someone adds a `cast` in a view or swaps the column and queries quietly go full-scan. Catch it at PR time, not in the on-call channel.
- **Roll out layout changes behind a shadow table.** Write the new layout to `events_v2`, run the real query suite against both, compare scan bytes and results, then atomically swap (Delta `ALTER TABLE ... RENAME`, or repoint the view). Never re-partition a hot table in place.
- **Monitor file count as a first-class metric.** Emit `numFiles` and `avg_file_mb` per table per load (Delta `DETAIL`, Iceberg `partitions` table) to your metrics backend. Alert when any partition crosses ~500 files or average file size drops below 32 MB — that's the early warning before planning time blows up. See [observability](../../../data-engineering-playbook/observability/README.md) for the wiring.
- **For streaming, separate write cadence from compaction cadence.** Let the stream write small; enable `autoCompact`, or run an async `OPTIMIZE` every N batches via `foreachBatch`. Don't try to make 30-second micro-batches emit 256 MB files directly — you'll just add latency.
- **Fleet view.** A wrong partition column on a shared table multiplies across every consumer's bill, not just the owner's job. When reviewing a new table's DDL, the partition spec gets the same scrutiny as the schema — it's the single cheapest performance decision and the most expensive one to undo.

## Code example

```python
import pyspark.sql.functions as F
from delta.tables import DeltaTable

def land_events(spark, src_path: str, tbl_path: str) -> None:
    raw = spark.read.json(src_path)

    df = (raw
          .withColumn("event_date", F.to_date("event_ts"))   # business date
          .withColumn("_salt", (F.rand() * 8).cast("int")))    # tame US write skew

    # right-size output: ~256 MB files, salt spreads hot keys across reducers
    (df.repartition("event_date", "_salt")
        .drop("_salt")
        .write.format("delta").mode("append")
        .option("maxRecordsPerFile", 2_000_000)
        .partitionBy("event_date")
        .save(tbl_path))

    # incremental compaction + skipping on the hot filter column
    spark.sql(f"""
        OPTIMIZE delta.`{tbl_path}`
        WHERE event_date >= current_date() - INTERVAL 3 DAYS
        ZORDER BY (customer_id)
    """)

    d = DeltaTable.forPath(spark, tbl_path).detail().collect()[0]
    avg_mb = (d["sizeInBytes"] / d["numFiles"]) / 1e6
    assert avg_mb >= 32, f"small files: avg {avg_mb:.0f} MB after OPTIMIZE"


# CI guard: the day someone breaks pruning, this fails the build
def test_hot_query_prunes(spark):
    plan = (spark.sql(
        "SELECT customer_id, count(*) FROM events "
        "WHERE event_date = '2024-03-15' GROUP BY customer_id")
        ._jdf.queryExecution().executedPlan().toString())
    assert "PartitionFilters: []" not in plan, "event_date predicate stopped pruning"
```

## Related topics

- [Shuffle Optimization](../shuffle-optimization/README.md) — shuffle vs storage partitions; align them only at the final write
- [Skew Handling](../skew-handling/README.md) — salting and the write-skew mechanics referenced above
- [File Sizing](../file-sizing/README.md) — target file size math in depth
- [Compaction](../compaction/README.md) — OPTIMIZE/auto-compaction scheduling
- [Bucketing](../bucketing/README.md) — the alternative to partitioning on high-cardinality keys
- [AQE](../aqe/README.md) — coalescing shuffle partitions; orthogonal to storage layout
