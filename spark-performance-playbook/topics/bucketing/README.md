# Bucketing

Pre-shuffling tables on disk so recurring joins and aggregations on the same key skip the shuffle entirely — the one optimization that moves work out of every future query into a one-time write.

## Problem

You have two large fact tables — say `orders` (1.2 TB) and `order_items` (3.4 TB) — joined on `order_id` in a dozen downstream jobs every day. Each job pays for a full sort-merge join: both sides get an `Exchange hashpartitioning(order_id, 1024)` followed by a `Sort`. In the Spark UI this shows up as:

- A shuffle stage with **Shuffle Write ~890 GB** on the larger side and a near-identical Shuffle Read on the join stage.
- Stage duration dominated by the shuffle: 42 min, with the join compute itself a small slice of that.
- The exact same shuffle re-executed in every job that touches these tables, because shuffle output is scratch — it is discarded after each application exits.

Broadcast won't save you here: both sides blow past `spark.sql.autoBroadcastJoinThreshold` (default 10 MB), so [broadcast joins](../broadcast-joins/README.md) are off the table. You are paying the shuffle tax on identical data over and over.

## Root cause

A sort-merge join requires both inputs co-partitioned on the join key so matching keys land on the same task. Spark guarantees this with a shuffle: `ShuffleExchangeExec` repartitions by `hash(order_id) % numPartitions`. The shuffle is correct but ephemeral — Catalyst has no way to know that yesterday's job already produced this exact partitioning, so it re-plans the `Exchange` from scratch every time.

Bucketing makes the partitioning a **persisted physical property of the table**. When you write a table bucketed by `order_id` into N buckets, each file already holds a deterministic hash range of the key. At read time the planner sees the table's bucket spec in the catalog, recognizes the data is already `hashpartitioning(order_id, N)`, and removes the `Exchange` node from the plan. The join becomes a bucket-local sort-merge with no network shuffle.

The mechanics are the same distribution requirement Catalyst enforces everywhere — see the EnsureRequirements rule discussion in the [Catalyst optimizer chapter](../../../data-engineering-playbook/spark-internals/catalyst/README.md) and the shuffle/exchange internals in the [partitioning chapter](../../../data-engineering-playbook/spark-internals/partitioning/README.md). Bucketing simply lets you satisfy that requirement at write time instead of read time.

## Detection

Confirm you have a recurring-shuffle problem before bucketing anything:

- **SQL tab / `explain("formatted")`**: look for `Exchange hashpartitioning(<join_key> ...)` on both sides of a `SortMergeJoin`. If the same `Exchange` signature shows up across multiple jobs joining the same tables, that shuffle is a fixed cost you can amortize.
- **Stages tab**: a shuffle-heavy stage where Shuffle Read/Write bytes are within ~10% of the input table size, and the stage's task time is dominated by `Shuffle Read Blocked Time`.
- **After bucketing, verify the win**: `explain("formatted")` on the bucketed join should show **no `Exchange`** on the bucketed sides — only `Scan parquet ... SelectedBucketsCount: N out of N`. That `SelectedBucketsCount` line is the proof the planner picked up the bucket spec.
- **Catalog check**: `DESCRIBE FORMATTED orders_bucketed` shows `Num Buckets`, `Bucket Columns`, and `Sort Columns`. If these are empty, the table isn't actually bucketed regardless of how it was written.
- **Small-files trap**: bucketing forces one file per bucket *per write task*. After a Spark write you can get `numBuckets × numWriteTasks` files. Check the file count in the table location — if it's far above `numBuckets`, the [file-sizing](../file-sizing/README.md) symptoms (tiny Parquet files, high open/close overhead) will eat your join savings.

## Optimization

Bucket both join tables on the same key into the **same bucket count**, and sort within buckets on the join key so the sort-merge skips its sort too.

```python
# Write once — bucket on the join key, identical bucket counts on both sides.
(orders
   .write
   .mode("overwrite")
   .format("parquet")
   .bucketBy(1024, "order_id")
   .sortBy("order_id")
   .saveAsTable("warehouse.orders_bucketed"))

(order_items
   .write
   .mode("overwrite")
   .format("parquet")
   .bucketBy(1024, "order_id")
   .sortBy("order_id")
   .saveAsTable("warehouse.order_items_bucketed"))
```

Required configs to actually get the shuffle elimination:

```properties
# Bucketing must be enabled (default true; verify it wasn't disabled fleet-wide).
spark.sql.sources.bucketing.enabled=true

# Let AQE coalesce the bucketed read so you don't pin 1024 tiny tasks.
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true

# AQE will skip coalescing on bucketed scans unless this is on (Spark 3.1+).
spark.sql.bucketing.coalesceBucketsInJoin.enabled=true
spark.sql.bucketing.coalesceBucketsInJoin.maxBucketRatio=4
```

That last pair matters: if `orders` has 1024 buckets and `order_items` has 256, normally Spark would re-shuffle to reconcile them. With `coalesceBucketsInJoin` enabled and a bucket ratio within `maxBucketRatio`, Spark coalesces the larger side's buckets (1024 → 256) in memory and still avoids the shuffle. Pick bucket counts as power-of-two multiples of each other so this works.

Sizing rule of thumb: target ~128–256 MB of data per bucket. For a 1.2 TB table that's roughly 1.2 TB / 200 MB ≈ 6000 — but go to the nearest power of two that keeps per-bucket files in range and matches your largest co-bucketed table. 1024 buckets at ~1.2 GB/bucket is on the high side; if the join stage shows hot tasks, that's your signal to split further or rely on AQE coalescing.

SQL equivalent:

```sql
CREATE TABLE warehouse.orders_bucketed (
  order_id BIGINT, customer_id BIGINT, order_ts TIMESTAMP, amount DECIMAL(12,2)
)
USING parquet
CLUSTERED BY (order_id) SORTED BY (order_id) INTO 1024 BUCKETS;
```

## Benchmark (representative)

A daily `orders ⋈ order_items` join, 1024 buckets each side, EMR 6.15 (Spark 3.4), 40× r6g.4xlarge executors. Numbers are from one workload — treat as directional, not universal.

| Metric | Before (sort-merge + shuffle) | After (bucketed join) | Notes |
|--------|------------------------------|-----------------------|-------|
| Join stage wall time | 42 min | 11 min | Shuffle stage eliminated from plan |
| Shuffle read | 890 GB | 0 GB | No `Exchange` on bucketed sides |
| Shuffle write | 890 GB | 0 GB | — |
| p99 task time | 18 min | 45 s | No skewed shuffle partition |
| Per-run EC2 cost | ~$31 | ~$9 | 40 nodes × runtime; spot pricing |
| One-time bucketed write | n/a | ~55 min | Amortized: paid once, read ~30×/day |

Assumptions: join key `order_id` is reasonably uniform (no single mega-key). If it were skewed, the bucketed read would still concentrate that key in one bucket — bucketing does **not** fix skew; see [skew-handling](../skew-handling/README.md). The cost win is real only because the same join runs many times against an immutable-ish table; for a one-shot join the write cost dominates and bucketing loses.

## Tradeoffs

- **Write amplification.** Every write must hash-partition into N buckets, adding a shuffle to the *write* job. You move cost from many reads to one write. Worth it only when read frequency × shuffle cost exceeds the write penalty.
- **Rigidity.** Bucket count is baked into the table. Changing N means rewriting the whole table. Two tables can only join shuffle-free if their bucket counts are equal or a clean multiple within `maxBucketRatio`. Pick N as a property of the *join relationship*, not one table.
- **Small files.** Without enforcing one task per bucket on write, you get `N × writeTasks` files. Repartition by the bucket key before writing, or run a periodic [compaction](../compaction/README.md) job.
- **No skew relief.** A hot key still lands in one bucket → one straggler task. Bucketing and [skew-handling](../skew-handling/README.md) (`spark.sql.adaptive.skewJoin.enabled`) solve different problems; you may need both.
- **Iceberg note.** If you're on Iceberg, prefer hidden partitioning with a `bucket(N, col)` transform over Hive-style bucketed tables — it gives the same read-side benefit with the engine managing the spec, and avoids the Hive bucketing incompatibilities between writers.

**Revert path**: bucketing is purely additive at the table level. To revert, point consumers back at the unbucketed source table (or drop the bucket spec and rewrite). Set `spark.sql.sources.bucketing.enabled=false` to force the planner to ignore bucket specs fleet-wide as an emergency kill switch — joins fall back to normal sort-merge shuffles, slower but correct.

## Production guidance

- **Roll out behind a new table, not in place.** Write `orders_bucketed` alongside `orders`, migrate one consumer, validate the plan shows `SelectedBucketsCount: N out of N` and the `Exchange` is gone, then migrate the rest. Never rewrite the source table consumers already depend on.
- **Pin the bucket spec as a contract.** Document `bucketBy(1024, "order_id")` somewhere enforced (table DDL in version control, a data contract). If a writer silently uses a different N, the planner reintroduces the shuffle and the regression is invisible except in cost.
- **Monitor the regression signal.** Alert on the join stage's `Shuffle Read Bytes` returning to non-zero. The whole point is zero shuffle on that stage; any nonzero value means a writer broke the bucket spec or `spark.sql.sources.bucketing.enabled` got flipped off.
- **Fleet config drift.** `spark.sql.bucketing.coalesceBucketsInJoin.enabled` is *off* by default in some distributions. Bake it into the cluster bootstrap, not per-job, or one team's mismatched bucket counts silently re-shuffle.
- **Validate after engine upgrades.** Bucketing read-side behavior changed meaningfully between Spark 2.4, 3.0, and 3.1+. Re-run the `explain` validation after any Spark version bump before assuming the shuffle is still eliminated.

## Code example

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .config("spark.sql.sources.bucketing.enabled", "true")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.bucketing.coalesceBucketsInJoin.enabled", "true")
         .config("spark.sql.bucketing.coalesceBucketsInJoin.maxBucketRatio", "4")
         .enableHiveSupport()
         .getOrCreate())

# One-time bucketed write. Repartition by the bucket key first so each bucket
# is written by a single task -> exactly N files, no small-files explosion.
N = 1024
(spark.table("warehouse.orders")
      .repartition(N, "order_id")
      .write.mode("overwrite").format("parquet")
      .bucketBy(N, "order_id").sortBy("order_id")
      .saveAsTable("warehouse.orders_bucketed"))

(spark.table("warehouse.order_items")
      .repartition(N, "order_id")
      .write.mode("overwrite").format("parquet")
      .bucketBy(N, "order_id").sortBy("order_id")
      .saveAsTable("warehouse.order_items_bucketed"))

# Downstream join — shuffle-free. Verify the plan before trusting it.
joined = (spark.table("warehouse.orders_bucketed").alias("o")
          .join(spark.table("warehouse.order_items_bucketed").alias("i"),
                on="order_id", how="inner"))

joined.explain("formatted")
# Expect on both scans:
#   Scan parquet warehouse.orders_bucketed ... SelectedBucketsCount: 1024 out of 1024
# Expect NO "Exchange hashpartitioning(order_id ...)" above the SortMergeJoin.

assert "Exchange hashpartitioning(order_id" not in joined._jdf.queryExecution().toString(), \
    "Bucket spec not picked up — shuffle reintroduced; check bucket counts and configs"
```
