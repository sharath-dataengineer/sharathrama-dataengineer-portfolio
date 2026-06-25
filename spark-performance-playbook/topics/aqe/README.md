# Adaptive Query Execution (AQE)

Re-plan the query at runtime using actual shuffle statistics, instead of trusting a static plan built from stale catalog stats.

## Problem

A pipeline joins a 1.8 TB partitioned `orders` fact to five dimensions. The optimizer thinks one dimension is 2.1 GB (stats were collected before a backfill deleted 90% of rows), so it commits to a `SortMergeJoin`. At runtime that dimension is actually 180 MB — small enough to broadcast — but the plan is frozen. What you see in the Spark UI:

- A `SortMergeJoin` node with two `Exchange (hashpartitioning)` children, each writing hundreds of GB of shuffle.
- The Stages tab shows exactly `spark.sql.shuffle.partitions` (2000) tasks per shuffle stage, even though most are nearly empty after a selective `WHERE`.
- A long tail in the task duration distribution: median task 1.4s, max task 28 minutes. The stage clock is pinned to that one straggler.
- Intermittent `ExecutorLostFailure` / `java.lang.OutOfMemoryError` on the build side when the optimizer under-estimates a join and tries a hash build that doesn't fit.

The job runs 52 minutes when it should run 12, and occasionally fails outright. Re-running rarely helps because the bad estimate is deterministic.

## Root cause

Catalyst produces one physical plan during `analyze → optimize → plan`, before a single byte is read. Join strategy and partition count are baked in based on `sizeInBytes` from the catalog or Iceberg/Delta manifests. Three things routinely make that estimate wrong:

1. **Stale table stats** — `ANALYZE TABLE` ran last week; the data changed since.
2. **Correlated-predicate underestimation** — Catalyst assumes column independence. `WHERE country='US' AND tier='PREMIUM'` multiplies two selectivities as if independent; when premium is overwhelmingly US, the real result is far smaller than estimated, and a broadcast-able output is planned as sort-merge.
3. **No per-key visibility** — the planner cannot know one join key holds 40% of rows. Skew is invisible until the shuffle actually lands.

AQE breaks the plan at every shuffle boundary. After a map stage completes, Spark reads `MapOutputStatistics` (per-partition byte counts) and re-optimizes the downstream sub-tree with real numbers. See the engine-level walkthrough in [data-engineering-playbook/spark-internals/aqe](../../../data-engineering-playbook/spark-internals/aqe/README.md), which covers how the `AdaptiveSparkPlanExec` node wraps and re-materializes stages.

```mermaid
flowchart LR
    A[Initial physical plan<br/>from stale stats] --> B[Run shuffle map stage]
    B --> C[Read MapOutputStatistics<br/>actual per-partition bytes]
    C --> D{Re-optimize sub-tree}
    D -->|small build side| E[SortMergeJoin → BroadcastHashJoin]
    D -->|many tiny partitions| F[Coalesce shuffle partitions]
    D -->|one partition >> median| G[Split skewed partition]
    E --> H[Run downstream stages]
    F --> H
    G --> H
```

The three runtime rewrites are: dynamic partition coalescing, dynamic join switching (sort-merge → broadcast), and skew-join splitting.

## Detection

| Where | Signal | Meaning |
|---|---|---|
| SQL tab → query DAG | `AdaptiveSparkPlan isFinalPlan=true` | AQE ran and locked a final plan |
| SQL tab → DAG | `AQEShuffleRead coalesced` node | Coalescing fired |
| SQL tab → DAG | `BroadcastHashJoin` where you wrote a plain join | Runtime join switch fired |
| SQL tab → DAG | `AQEShuffleRead skewed` / `skewedPartitions` metric > 0 | Skew split fired |
| Stages tab | Task count well below `shuffle.partitions` | Coalescing worked |
| Node tooltip | `number of coalesced partitions: 420` (was 2000) | Coalesce ratio |
| Event log | `SparkListenerSQLAdaptiveExecutionUpdate` events | Plan was revised at least once |

Quick negative check: if `AdaptiveSparkPlan isFinalPlan=true` is present but there are **zero** `AQEShuffleRead`/`Broadcast` rewrites and no `SQLAdaptiveExecutionUpdate` events, AQE is on but had nothing to do — your initial plan was already fine, or there are no shuffle boundaries to re-plan (e.g. a map-only job).

```python
import json
from pathlib import Path

def aqe_reoptimizations(event_log: str) -> int:
    """Count AQE plan revisions in a Spark event log. Zero = AQE never changed the plan."""
    n = 0
    for line in Path(event_log).read_text().splitlines():
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if ev.get("Event") == "org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate":
            n += 1
    return n
```

## Optimization

Enable AQE and give it room to work. Coalescing can only *reduce* partition count, never increase it, so start `shuffle.partitions` high (4× your expected post-coalesce count) and let AQE merge down.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", str(128 * 1024 * 1024))  # ~128 MB target
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionNum", "1")

# Runtime broadcast switch. Set the adaptive threshold HIGHER than the static one
# so AQE catches dims the static planner missed.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(30 * 1024 * 1024))            # static, plan-time
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(256 * 1024 * 1024))  # runtime

# Skew join: split partitions that are both >3x the median AND >64 MB
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", str(64 * 1024 * 1024))

# Eliminates probe-side shuffle after a runtime broadcast switch
spark.conf.set("spark.sql.adaptive.localShuffleReader.enabled", "true")

# Headroom for coalescing — start high, AQE merges down
spark.conf.set("spark.sql.shuffle.partitions", "2000")
```

Key relationships that bite people:

- `skewedPartitionFactor` of 5 (the default) is too conservative for most real workloads; 3 catches more without false positives. Both the factor *and* the byte threshold must trip before a partition is split.
- AQE skew-join only applies to sort-merge / shuffle-hash joins. If a join already broadcasts, probe-side skew is **not** handled — that case needs salting (see [skew-handling](../skew-handling/README.md)).
- A good initial plan means fewer re-optimization cycles. Refreshing stats after a load reduces the work AQE has to undo:

```sql
ANALYZE TABLE catalog.products COMPUTE STATISTICS FOR ALL COLUMNS;
```

## Benchmark (representative)

Workload: `orders` (1.8 TB, partitioned by `order_date`) joined to 5 dimensions (~800 MB total), then aggregated. 40 × r5.4xlarge executors on EMR/Spark 3.5. Numbers are medians over 5 runs; absolute values depend heavily on data layout — treat ratios, not absolutes, as the signal.

| Metric | AQE off | AQE default | AQE tuned (factor=3, advisory=128 MB) |
|---|---|---|---|
| Job runtime | 52 min | 19 min | 12 min |
| Effective shuffle partitions | 2000 | 2000 | 420 (coalesced) |
| Sort-merge → broadcast switches | 0 | 2 | 4 |
| Skew splits triggered | 0 | 3 | 7 |
| Shuffle write | 1.1 TB | 720 GB | 580 GB |
| p99 task duration | 28 min | 4.2 min | 1.8 min |
| Executor OOM failures | 2 | 0 | 0 |
| Cluster cost (on-demand) | ~$78 | ~$29 | ~$18 |

The biggest single win is the runtime broadcast switch killing the 1.1 TB sort-merge shuffle; coalescing then removes the empty-partition scheduling tax that AQE-default still pays.

## Tradeoffs

- **Re-planning latency.** Each stage boundary adds ~100–500 ms to read stats and re-optimize. Negligible for batch; for sub-second Structured Streaming micro-batches it can dominate — measure before enabling there.
- **Coalesced tasks do more work.** Merging 2000 partitions into 420 means each surviving task holds ~5× the data. Watch executor GC and `spark.sql.adaptive.advisoryPartitionSizeInBytes` — set it too high and you reintroduce memory pressure and spill.
- **Runtime broadcast raises driver pressure.** A switch collects the build side to the driver before broadcasting; a dimension that grew past your mental model can OOM the driver. Keep `spark.sql.adaptive.autoBroadcastJoinThreshold` aligned with `spark.driver.maxResultSize`.
- **Plan non-determinism.** The chosen plan now depends on data, so plan-level regression tests become flaky. For those, disable per-query with `spark.sql.adaptive.enabled=false`.

Revert path: AQE is a single boolean. Set `spark.sql.adaptive.enabled=false` (per-job override beats cluster default) and you are back on the static planner immediately — no code change, no recompute of upstream tables.

## Production guidance

- Roll out via cluster policy / default conf, not per-job, so the whole fleet is consistent — but allow per-job override for the streaming jobs that don't want it.
- Canary on one high-volume pipeline first. Compare effective partition count and runtime in the Spark UI before vs after; confirm `AQEShuffleRead` nodes actually appear. "AQE is on" and "AQE is doing something" are different claims.
- Watch for the rare regression: when stats are *misleading* (not just stale), AQE can occasionally pick a worse plan. Add a cheap post-stage assertion on output row counts so a bad plan fails loud instead of silently doubling cost.
- Track the fleet-level signal: count `SparkListenerSQLAdaptiveExecutionUpdate` events per job in your event-log pipeline. A job that suddenly stops re-optimizing usually means an upstream change (new partitioning, fresh stats) — worth a look, not always a problem.
- Keep `spark.sql.shuffle.partitions` high enough fleet-wide that AQE always has coalescing headroom; under-provisioning it is the most common reason teams see "AQE enabled but no improvement."

## Code example

A fact-dim aggregation that exercises all three AQE rewrites — coalescing the post-aggregation shuffle, switching the small-dim join to broadcast, and splitting the skewed `customer_id`.

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("aqe-fact-dim").getOrCreate()

for k, v in {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": str(128 * 1024 * 1024),
    "spark.sql.adaptive.autoBroadcastJoinThreshold": str(256 * 1024 * 1024),
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": str(64 * 1024 * 1024),
    "spark.sql.shuffle.partitions": "2000",
}.items():
    spark.conf.set(k, v)

orders = spark.read.table("warehouse.orders")          # 1.8 TB, partitioned by order_date
products = spark.read.table("catalog.products")        # ~180 MB after filter — AQE will broadcast it
customers = spark.read.table("catalog.customers")      # join key customer_id is heavily skewed

daily = (
    orders.filter(F.col("order_date") >= "2026-01-01")
    .join(products.filter(F.col("category") == "Electronics"), "product_id")  # → BroadcastHashJoin at runtime
    .join(customers, "customer_id")                                           # skewed → split at runtime
    .groupBy("order_date", "region")
    .agg(F.sum("revenue_usd").alias("revenue"))
)

# Inspect the FINAL adaptive plan — look for BroadcastHashJoin and AQEShuffleRead nodes
daily.explain(mode="formatted")

daily.write.mode("overwrite").partitionBy("order_date").saveAsTable("marts.daily_revenue")
```

Confirm in `explain(mode="formatted")` that the top node is `AdaptiveSparkPlan isFinalPlan=true`, the products join rendered as `BroadcastHashJoin`, and at least one `AQEShuffleRead` shows coalesced or skewed partitions.

## Related topics

- [Broadcast joins](../broadcast-joins/README.md) — the runtime switch uses the same broadcast mechanism and the same driver constraints
- [Skew handling](../skew-handling/README.md) — AQE skew-join is one strategy; salting covers the broadcast-side case AQE can't
- [Shuffle optimization](../shuffle-optimization/README.md) — coalescing only matters relative to your shuffle partition count
- [Memory tuning](../memory-tuning/README.md) — coalesced tasks and runtime broadcasts both change the memory profile
- [Partitioning](../partitioning/README.md) — table partitioning and DPP decide which AQE rewrites can fire
