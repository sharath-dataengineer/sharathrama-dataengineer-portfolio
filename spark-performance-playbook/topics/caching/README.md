# Caching & Persistence

Knowing when to materialize a DataFrame in memory — and, more often, when *not* to — instead of letting Spark recompute lineage every time you touch it.

## Problem

You have a DataFrame that several downstream branches consume: an ML feature table that feeds 4 model trainings, a deduped event set that you join against three dimensions, or an intermediate aggregate referenced inside a loop. The Spark UI shows the same expensive scan + join + aggregate stages repeating once per action. Wall-clock time scales linearly with the number of consumers even though the data hasn't changed.

The symptom in the UI:

- In the **SQL** tab, the same subtree of `Scan parquet` → `Filter` → `Exchange` → `HashAggregate` appears under multiple separate query executions, each re-reading from S3.
- In the **Stages** tab, you see N copies of an identical stage (same number of tasks, same input bytes, same shuffle write) that should logically have run once.
- For iterative workloads (GraphX, MLlib `LogisticRegression`, custom gradient loops), input read bytes in the executor metrics grow as `iterations × dataset_size` instead of staying flat after the first pass.

The opposite pathology is just as common and more insidious: someone sprinkled `.cache()` everywhere, executors are now spending 40% of heap on a `MemoryStore` that's 80% spilled to disk, GC pause time is climbing, and tasks that read "cached" blocks are slower than recomputing them.

## Root cause

A Spark DataFrame is a *logical plan*, not data. Every action (`count`, `write`, `collect`) walks that plan and re-executes it from the leaves. There is no automatic cross-action memoization — Catalyst will deduplicate work *within* a single query execution (via `ReuseExchange`/`ReuseSubquery`), but the moment you trigger a second action, the engine rebuilds from source. Reading a variable twice in Python is free; reading a DataFrame twice triggers two full plans.

`persist()` inserts an `InMemoryRelation` node into the plan. The first action that hits it computes the child subtree and stores the resulting partitions in the `BlockManager` — either as deserialized JVM objects (`MEMORY_ONLY`), Tungsten-serialized bytes (`MEMORY_ONLY_SER`), or on local disk. Subsequent actions short-circuit at that node and read blocks instead of recomputing. The win is real only when recomputation cost > block-read cost, and when the blocks actually fit without evicting things you need more.

The failure modes trace back to the storage layer:

- **`MEMORY_ONLY` with objects that don't fit** → LRU eviction silently drops partitions, so the "cached" relation is *partially* recomputed on every access. You pay caching overhead and recomputation cost.
- **Deserialized caching of wide rows** → JVM object overhead can be 2–5× the on-disk Parquet size, blowing the storage fraction and starving execution memory, which triggers shuffle spill in unrelated stages.
- **Caching upstream of a narrow filter** → you materialize 500 GB to serve a query that only needed 5 GB after predicate pushdown, defeating the optimizer.

The unified memory model (`spark.memory.fraction`, default 0.6) splits region between execution and storage. Cached blocks live in the storage pool but can be evicted under execution pressure — so caching is never a hard guarantee. For the underlying mechanics see the [Tungsten memory chapter](../../../data-engineering-playbook/spark-internals/tungsten/README.md) and how this interacts with [AQE coalescing](../aqe/README.md).

## Detection

| Signal | Where | What you're looking for |
|---|---|---|
| Repeated identical stages | Stages tab | Same input bytes / shuffle write across multiple jobs from one app |
| Cache hit ratio | **Storage** tab | `Fraction Cached < 100%` on an RDD you expected fully cached → eviction |
| Spilled cache | Storage tab | `Size on Disk > 0` for `MEMORY_AND_DISK` → memory pressure |
| Deserialized bloat | Storage tab | `Size in Memory` ≫ source Parquet size → switch to `_SER` |
| Plan node | `df.explain()` | `InMemoryTableScan` / `InMemoryRelation` confirms cache is wired in |
| Recompute leak | SQL tab DAG | `InMemoryRelation` *absent* where you expected reuse → cache not hit |
| GC pressure | Executors tab | GC time > 10% of task time after adding caches |

In the event log, check `SparkListenerBlockManagerAdded`/`BlockUpdated` events and the `Memory Used` / `Disk Used` columns on the Executors tab. If `Storage Memory` reads `38.2 GB / 40 GB` you're one large action away from eviction. The decisive test: run the workload, look at whether `InMemoryTableScan` appears in the physical plan of the *second* consuming query. If it doesn't, your cache isn't being used and you're recomputing.

A quick programmatic check:

```python
spark.sparkContext._jsc.sc().getRDDStorageInfo()  # per-RDD memory/disk/partition cached
```

## Optimization

The decision tree, in priority order:

1. **Don't cache — restructure instead.** If the data feeds one linear chain, caching adds overhead for zero reuse. If branches diverge after a shuffle, AQE's `ReuseExchange` may already share the shuffle files for free.
2. **Cache only when reuse count ≥ 2 *and* the cached node is downstream of all selective filters/projections.** Push `select` and `filter` *before* `.cache()` so you materialize the minimum.
3. **Pick the storage level deliberately.** Defaults: `cache()` == `persist(MEMORY_AND_DISK)` for DataFrames (deserialized), `MEMORY_ONLY` for RDDs.

```python
from pyspark.storagelevel import StorageLevel

# Wide rows, memory-constrained cluster: serialize to cut footprint ~2-4x
df.persist(StorageLevel.MEMORY_ONLY_SER)

# Large intermediate that won't fit but recompute is very expensive
df.persist(StorageLevel.MEMORY_AND_DISK)

# Tolerate node loss without recompute on critical long jobs (2x storage cost)
df.persist(StorageLevel.MEMORY_AND_DISK_2)
```

Relevant configs:

| Config | Default | When to change |
|---|---|---|
| `spark.memory.fraction` | `0.6` | Raise to `0.7–0.75` on cache-heavy ML jobs with little shuffle |
| `spark.memory.storageFraction` | `0.5` | Raise toward `0.6` if cached blocks keep getting evicted |
| `spark.sql.cache.serializer` | Kryo-based columnar | Leave as-is; columnar in-memory format is already compressed |
| `spark.sql.inMemoryColumnarStorage.compressed` | `true` | Keep on — cheap CPU for large memory savings |
| `spark.sql.inMemoryColumnarStorage.batchSize` | `10000` | Lower if cache build OOMs on very wide rows |

4. **Always pair `persist()` with `unpersist()`.** Caches survive until eviction or app end; in long-running jobs and notebooks they leak. Call `df.unpersist(blocking=False)` the moment the last consumer finishes.
5. **Materialize the cache deliberately.** `persist()` is lazy — the first *action* populates blocks. Force it with a cheap eager pass so you control *when* the cost is paid: `df.persist().count()` ... but note `count()` may short-circuit and not materialize every column under some optimizations; `df.foreach(lambda _: None)` is a more reliable forcing function for full materialization.

For repeated *cross-query* or cross-job reuse of the same physical scan, prefer storage-engine help over Spark memory: Z-ordering / sort + [file sizing](../file-sizing/README.md) and [bucketing](../bucketing/README.md) on the source table so the scan is cheap enough that caching becomes unnecessary.

## Benchmark (representative)

Workload: feature DataFrame (deduped + joined to 3 dims, ~180 GB logical) consumed by 4 downstream model trainings. EMR 6.x, Spark 3.4, 20× `r5.4xlarge` executors, S3 Parquet source. Numbers are illustrative of the pattern, not a single audited run.

| Metric | No cache | `MEMORY_ONLY` (didn't fit) | `MEMORY_ONLY_SER` | Notes |
|---|---|---|---|---|
| Total wall clock | 64 min | 51 min | 22 min | 4× consumers |
| Source bytes read (S3) | 720 GB | ~430 GB | 180 GB | 4× re-read vs 1× |
| Cache footprint | — | 410 GB (62% cached, 38% evicted) | 165 GB (100% cached) | deserialized bloat |
| GC time / task time | 6% | 19% | 8% | object churn |
| p99 task (consumer stage) | 4.8 min | 3.1 min | 41 sec | recompute vs block read |
| Approx EMR cost / run | $9.40 | $7.60 | $3.30 | r5.4xlarge on-demand |

Assumptions: S3 read throughput ~ saturated, dims broadcastable, no concurrent tenants competing for the same executors. The `MEMORY_ONLY` row is the cautionary case — partial eviction made it only marginally better than no cache while spiking GC. Serialized caching that *fit* delivered the real win.

## Tradeoffs

- **Memory pressure.** Cached blocks compete with execution memory. A cache that fits today evicts tomorrow when input grows 30% — and eviction is silent. Budget storage at the *peak* dataset size, not the average.
- **Eviction is not an error.** Spark will happily drop your cache to satisfy a shuffle and recompute on next access. If correctness or latency depends on the cache being present, that's a fragile design; checkpoint instead.
- **`unpersist` discipline.** Forgotten caches in long-lived sessions (Thrift server, structured streaming, notebooks) accumulate until the BlockManager thrashes. This is a top cause of "the cluster was fine for 6 hours then degraded."
- **Caching can hide a real fix.** If you're caching to avoid an expensive scan, the durable fix is often [compaction](../compaction/README.md) / file sizing on the source, not Spark heap.
- **Revert path:** caching is purely additive and stateless — delete the `.persist()`/`.cache()` calls and the job recomputes correctly, just slower. No data migration, no plan compatibility concern. This makes it one of the safest optimizations to roll back.

## Production guidance

- **Roll out behind a flag.** Gate `persist()` calls on a job parameter so you can disable caching per-run without a deploy if you observe executor OOM or GC regression.
- **Monitor the regression, not just the win.** Alert on executor GC time fraction (> 15%), `MemoryStore` eviction count, and disk spill bytes — caching wins on wall-clock can quietly cost you stability. Pull these from the event log or the Spark metrics sink (`spark.metrics.conf` → StatsD/Prometheus).
- **Size for the fleet.** A storage level that fits on `r5.4xlarge` will spill on `r5.2xlarge`. Pin the storage level to the instance memory profile, or compute the cache budget from `spark.executor.memory * spark.memory.fraction * spark.memory.storageFraction` and assert your estimated cache size is under it before enabling.
- **Validate the cache is actually used** in CI by asserting `InMemoryTableScan` appears in `df._jdf.queryExecution().executedPlan().toString()` for the second consumer — a cache that silently isn't hit is pure overhead.
- **For streaming**, never cache an unbounded DataFrame; cache only static side inputs (broadcast dims) and refresh them on a controlled cadence.

## Code example

```python
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

# Build the reusable feature table. Push projection + filter BEFORE persist
# so we materialize the minimum, not the raw 500GB scan.
features = (
    spark.read.parquet("s3://lake/events/")
    .where(F.col("event_date").between("2026-05-01", "2026-05-31"))
    .select("user_id", "feature_a", "feature_b", "label")   # prune columns first
    .join(F.broadcast(spark.table("dim_user")), "user_id")
    .dropDuplicates(["user_id", "event_date"])
)

# Serialize: wide-ish rows on a memory-constrained cluster.
features.persist(StorageLevel.MEMORY_ONLY_SER)

# Force materialization deterministically so the cost is paid once, here.
features.foreach(lambda _: None)

# Confirm it's wired in — should show InMemoryTableScan.
features.filter(F.col("label") == 1).explain()

try:
    for model_cfg in MODEL_CONFIGS:        # 4 reuses → caching pays off
        train_model(features, model_cfg)
finally:
    # Always release, even on failure, so the session doesn't leak blocks.
    features.unpersist(blocking=False)
```

```sql
-- SQL equivalent for the Thrift server / Spark SQL path.
-- LAZY defers materialization to the first SELECT; OPTIONS sets storage level.
CACHE LAZY TABLE features
  OPTIONS ('storageLevel' = 'MEMORY_ONLY_SER')
AS
SELECT e.user_id, e.feature_a, e.feature_b, e.label
FROM   events e
JOIN   dim_user d ON e.user_id = d.user_id
WHERE  e.event_date BETWEEN DATE '2026-05-01' AND DATE '2026-05-31';

-- ... downstream queries hit InMemoryTableScan ...

UNCACHE TABLE features;   -- release when the batch finishes
```

See also: [`examples/caching.py`](../../examples/caching.py) and [`examples/caching.sql`](../../examples/caching.sql) for the runnable versions, and [memory tuning](../memory-tuning/README.md) for the execution-vs-storage split that governs whether a cache survives.
