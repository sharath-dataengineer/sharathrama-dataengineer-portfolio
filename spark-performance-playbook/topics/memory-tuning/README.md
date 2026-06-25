# Memory Tuning

Sizing executor memory to the workload's real execution and storage pressure — so you stop paying for GC, spill, and OOM retries.

## Problem

A nightly join of a 1.2 TB fact table against three dimension tables runs on the cluster default `spark.executor.memory=8g`. It "works" for a quarter, then starts failing as data grows. The signatures, in the order an on-call engineer sees them:

- The Spark UI **Executors** tab shows **GC Time** at 28–35% of task time. Task duration is bimodal — most tasks finish in 12s, a tail finishes in 50s+ because a Stop-The-World G1 collection landed on them.
- The **Stage** detail page shows **Shuffle Spill (Disk)** climbing into the hundreds of GB. A sort-merge join that should stream through memory is round-tripping sort buffers to local SSD.
- Then the hard failure in the executor log:

```
java.lang.OutOfMemoryError: Java heap space
  at org.apache.spark.util.collection.unsafe.sort.UnsafeInMemorySorter.reset
ExecutorLostFailure (executor 47 exited caused by one of the running tasks)
  Reason: Container killed by YARN for exceeding memory limits.
  9.1 GB of 9 GB physical memory used. Consider boosting
  spark.executor.memoryOverhead.
```

Two distinct deaths hide here. The first (`OutOfMemoryError: Java heap space`) is the JVM heap exhausting. The second (`Container killed by YARN`) is the *container* exceeding `executor.memory + memoryOverhead` — the heap was fine, but off-heap shuffle/Netty buffers blew the cgroup limit. They demand opposite fixes, which is why "just give it more memory" guesses wrong half the time.

## Root cause

Spark's unified memory model (`UnifiedMemoryManager`, default since 2.0) splits each executor heap into four regions:

```mermaid
flowchart TB
    Container["Container limit (YARN/K8s cgroup)\n= executor.memory + memoryOverhead + pyspark.memory"]
    Container --> Heap["JVM heap = spark.executor.memory"]
    Container --> Overhead["memoryOverhead\nNetty shuffle buffers, NIO, JVM native, off-heap"]
    Container --> Py["pyspark.memory\nPython worker processes"]
    Heap --> Reserved["Reserved ~300 MB"]
    Heap --> User["User memory = heap × (1 - memory.fraction)\nUDF objects, your HashMaps"]
    Heap --> Pool["Unified pool = heap × memory.fraction (0.6)"]
    Pool --> Exec["Execution: sort/agg/join buffers (Tungsten)"]
    Pool --> Stor["Storage: cache(), broadcast blocks"]
    style Exec fill:#d4edda
    style Stor fill:#cce5ff
    style Overhead fill:#fff3cd
```

Execution and Storage share the pool dynamically and each can borrow the other's space — **but execution memory acquired mid-sort cannot be evicted.** When a sort-merge join's `UnsafeExternalSorter` needs another page and the pool is full of cached blocks it can't evict fast enough, it spills to disk. When even spill can't keep pace (or a single skewed partition is too big to spill in time), the allocation throws `OutOfMemoryError`.

The Tungsten engine allocates these sort/aggregation buffers as `UnsafeRow` pages. On-heap, those pages *are* live GC objects — so a 40 GB heap full of sort pages is 40 GB the G1 collector must repeatedly scan, which is the GC% spiral. Off-heap, the same pages live outside the heap and the collector never sees them. That mechanic is covered in the engine chapter: [Tungsten memory & code generation](../../../data-engineering-playbook/spark-internals/tungsten/README.md).

The container kill is a separate accounting: shuffle write buffers, Netty, and Arrow batches for pandas UDFs are charged to `memoryOverhead`, not the heap. The default overhead (`max(384 MB, 0.1 × heap)`) is fine for an 8 GB heap and badly undersized once you have wide shuffles or PySpark.

## Detection

Find which death you have *before* changing configs.

| Signal | Where | Means |
|---|---|---|
| GC Time / Task Time > 10% | Executors tab, `Task Time (GC Time)` column | Heap under pressure or storage region pinning cached data the collector can't free |
| Shuffle Spill (Disk) > 0 | Stage detail → Summary Metrics | Execution memory undersized; sort/agg buffers overflowing to local disk |
| `OutOfMemoryError: Java heap space` | Executor stderr | Heap region exhausted — usually skew or undersized execution pool |
| `Container killed by YARN ... exceeding memory limits` | Driver log / RM | Container exceeded `executor.memory + memoryOverhead`; raise overhead, not heap |
| `OutOfDirectMemoryError` (Netty) | Executor stderr | Off-heap / direct buffer exhaustion; raise `memoryOverhead` or `MaxDirectMemorySize` |
| Bimodal task duration | Event timeline | GC pauses landing on a subset of tasks |

In the SQL tab, expand the physical plan: a `SortMergeJoin` or `HashAggregate` node sitting above a large `Exchange` with high spill is the consumer. A `BroadcastHashJoin` whose build side is near `spark.sql.autoBroadcastJoinThreshold` is a candidate to OOM the driver during the broadcast collect — see [broadcast-joins](../broadcast-joins/README.md).

The cheapest fleet-wide detector parses event logs for spill (run it in CI against staging event logs):

```python
import json

def spill_offenders(event_log_path: str, min_disk_mb: float = 256.0):
    """Tasks whose Tungsten buffers overflowed to disk — execution memory too small."""
    out = []
    with open(event_log_path) as f:
        for line in f:
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            if e.get("Event") != "SparkListenerTaskEnd":
                continue
            m = e.get("Task Metrics", {})
            disk_mb = m.get("Disk Bytes Spilled", 0) / 1e6
            if disk_mb >= min_disk_mb:
                out.append({
                    "stage": e.get("Stage ID"),
                    "mem_spill_mb": round(m.get("Memory Bytes Spilled", 0) / 1e6, 1),
                    "disk_spill_mb": round(disk_mb, 1),
                })
    return sorted(out, key=lambda r: r["disk_spill_mb"], reverse=True)
```

## Optimization

Apply in this order; stop when GC% < 10% and disk spill is gone.

**1. Fix the container kill first (cheap, no parallelism cost).** Raise overhead before touching the heap:

```properties
spark.executor.memoryOverhead       4g     # explicit; default 0.1×heap is too low for wide shuffles + PySpark
spark.executor.memoryOverheadFactor 0.15   # Spark 3.3+, if you prefer a factor over an absolute
```

**2. Right-size the heap to execution need.** For a sort-merge workload, budget execution ≈ 2.5× the per-executor partition footprint, then back out the heap through `memory.fraction`:

```python
# 1.2 TB input / 80 executors = 15 GB per executor
# execution buffer ~2.5x for sort-merge   -> 37.5 GB unified-pool need
# heap = pool / memory.fraction(0.6)       -> ~62.5 GB  -> round to 64g
```

```properties
spark.executor.memory          64g
spark.executor.memoryOverhead  8g
spark.executor.cores           5     # 5 tasks/executor; keeps per-task memory ~ 7-8 GB and HDFS throughput healthy
spark.memory.fraction          0.75  # join-heavy, little caching -> give execution more of the heap
spark.memory.storageFraction   0.3   # eviction floor for cache, not a hard reservation
```

`storageFraction` is the floor below which storage blocks are *not* evicted — it does not pin that space when storage is empty. For a no-cache join pipeline, push `memory.fraction` to 0.75–0.8 and `storageFraction` down to 0.2–0.3.

**3. Move execution off-heap when GC% stays high on big heaps.** This takes the Tungsten sort/agg pages out of the collector's reach:

```properties
spark.memory.offHeap.enabled   true
spark.memory.offHeap.size      20g   # counts against the container; reserve OS headroom
spark.executor.memory          40g   # shrink heap — G1 now scans 40g, not 64g
spark.executor.memoryOverhead  4g
# container total = 40 + 20 + 4 = 64g, same footprint, far less GC
```

**4. Let AQE absorb runtime skew and over-partitioning** so you don't have to over-provision memory for the worst partition:

```properties
spark.sql.adaptive.enabled                        true
spark.sql.adaptive.coalescePartitions.enabled     true
spark.sql.adaptive.skewJoin.enabled               true
spark.sql.adaptive.advisoryPartitionSizeInBytes   128m
```

Skew is the single most common cause of single-executor OOM; details in [skew-handling](../skew-handling/README.md) and [aqe](../aqe/README.md).

**5. G1GC flags for heaps ≥ 32 GB** — the default 8 MB region size creates too many regions and inflates collection bookkeeping:

```properties
spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:G1HeapRegionSize=16m \
  -XX:InitiatingHeapOccupancyPercent=35 -XX:MaxGCPauseMillis=300 -XX:+ParallelRefProcEnabled
```

## Benchmark (representative)

Workload: 1.2 TB fact table, three sort-merge joins, no caching. Cluster: 80 executors on `r5.4xlarge` (16 vCPU / 128 GB), EMR 6.x / Spark 3.4, local NVMe for shuffle. Numbers are medians over five runs; assume warm S3 and stable cluster.

| Config | Heap + overhead | GC % | Disk spill | Stage runtime | OOM/container kills | Approx run cost |
|---|---|---|---|---|---|---|
| Default | 8g + 1g | 31% | 420 GB | 61 min | 4 | $46 (incl. retries) |
| Bigger heap | 32g + 4g | 12% | 45 GB | 28 min | 0 | $21 |
| Right-sized + memFrac 0.75 | 64g + 8g | 4% | 0 GB | 14 min | 0 | $11 |
| Off-heap execution | 40g + 20g off-heap + 4g | 2% | 0 GB | 11 min | 0 | $9 |

Cost is wall-clock × on-demand `r5.4xlarge` rate and is illustrative — the durable win is removing the 4 OOM retries (each retry re-ran the full failed stage) and the 420 GB of avoidable NVMe I/O. AQE skew-join handling was on for all rows except Default.

## Tradeoffs

| Move | Buys you | Costs you | Revert |
|---|---|---|---|
| Larger heap | No spill, no OOM | Fewer executors per node → lower task parallelism; longer GC if heap stays on-heap | Lower `spark.executor.memory`, raise instance count |
| `memory.fraction` ↑ | More execution headroom | Squeezes user memory — UDF/HashMap OOM risk | Drop back toward 0.6 |
| Off-heap execution | Removes GC from sort buffers | Harder to debug (`OutOfDirectMemoryError` has no heap dump); needs OS reservation | `spark.memory.offHeap.enabled=false`, restore heap |
| Bigger `memoryOverhead` | Stops container kills | Less heap available within a fixed container budget | Lower overhead if direct-memory errors are absent |
| Aggressive G1 pause target | Shorter pauses | More frequent collections, higher CPU | Remove `extraJavaOptions`, fall back to defaults |

Every config here is a session/submit-time property, so the revert path is "redeploy with the previous values" — no data migration, no plan changes. Keep the prior config in the job's launch template so rollback is one variable.

## Production guidance

- **Verify the container fits the node first.** `executor.memory + memoryOverhead + offHeap.size + pyspark.memory` must sit inside the node's allocatable RAM minus daemons. On YARN, cross-check `yarn.nodemanager.resource.memory-mb`; on K8s, the pod limit. The single most common rollout failure is requesting a container the scheduler can't place — pods stay `Pending`, jobs never start.
- **Roll out per-pipeline, not fleet-wide.** Memory profiles differ between join-heavy ETL and cache-heavy ML feature jobs (the latter wants higher `storageFraction`, not lower). Apply at job submit, canary one pipeline for a week, compare GC% and spill against the prior event logs before templating.
- **Monitor the regression, not just the deploy.** Emit `GC Time / Task Time` and `Disk Bytes Spilled` per stage to your metrics backend (parse the event log or use a `SparkListener`). Alert when GC% crosses 15% or spill reappears — that is the early warning that input grew past your sizing assumptions, usually weeks before the next OOM.
- **Don't let one knob mask skew.** If a single executor OOMs while the rest idle, that's data skew, not undersized memory — throwing heap at it wastes money fleet-wide. Confirm with the task-size distribution in the Stage page before resizing.
- **PySpark is a separate budget.** Python workers run outside the JVM; cap them with `spark.executor.pyspark.memory` so a pandas UDF that materializes a large frame fails loudly with a Python `MemoryError` instead of triggering an opaque container kill.

## Code example

End-to-end: build a session sized for a sort-merge join pipeline, then keep a UDF inside a bounded Python budget.

```python
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("fact-dim-join")
    # heap sized to execution need, overhead set explicitly
    .config("spark.executor.memory", "40g")
    .config("spark.executor.memoryOverhead", "4g")
    .config("spark.executor.cores", "5")
    # off-heap execution: keep Tungsten sort pages out of the G1 collector
    .config("spark.memory.offHeap.enabled", "true")
    .config("spark.memory.offHeap.size", "20g")
    .config("spark.memory.fraction", "0.75")
    .config("spark.memory.storageFraction", "0.3")
    # AQE absorbs skew + over-partitioning so worst-case memory stays bounded
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
    # bound the Python worker so a fat UDF fails loud, not as a container kill
    .config("spark.executor.pyspark.memory", "2g")
    .getOrCreate()
)

fact = spark.read.parquet("s3://lake/fact_events/")     # ~1.2 TB
dim = spark.read.parquet("s3://lake/dim_account/")       # small enough to broadcast

# Force the small side to broadcast instead of a memory-hungry sort-merge.
joined = fact.join(F.broadcast(dim), on="account_id", how="inner")

# Prefer a native window over a pandas UDF — runs in Tungsten, no Python heap,
# no Arrow batch charged to memoryOverhead.
w = Window.partitionBy("account_id").orderBy("event_ts")
result = joined.withColumn("running_amount",
                           F.sum("amount").over(w.rowsBetween(Window.unboundedPreceding,
                                                              Window.currentRow)))

result.write.mode("overwrite").parquet("s3://lake/enriched_events/")
```

## Related topics

- [broadcast-joins](../broadcast-joins/README.md) — broadcast build side consumes driver and executor heap; size the threshold against it
- [skew-handling](../skew-handling/README.md) — skewed partitions OOM a single executor; the more frequent cause than global undersizing
- [shuffle-optimization](../shuffle-optimization/README.md) — shuffle buffers are charged to `memoryOverhead`, not the heap
- [aqe](../aqe/README.md) — runtime coalescing and skew-join split keep worst-case partition memory bounded
- [Tungsten internals](../../../data-engineering-playbook/spark-internals/tungsten/README.md) — why off-heap `UnsafeRow` pages dodge the G1 collector
