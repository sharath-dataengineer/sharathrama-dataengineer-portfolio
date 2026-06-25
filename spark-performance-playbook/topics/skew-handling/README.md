# Skew Handling

How to recognize, measure, and neutralize partition skew — the single most common cause of a Spark stage that "is 99% done" for 40 minutes.

## Problem

You launch a join or a `groupBy` and the Spark UI Stages tab shows a stage at 1,999/2,000 tasks complete almost immediately. The progress bar sits at 99% and stops moving. One task keeps running. The executor logs for that task show GC pauses climbing past 15s, then `Shuffle Spill (Disk)` starts ticking up into the gigabytes, and eventually you get either a 40-minute straggler or an outright failure:

```
ExecutorLostFailure (executor 23 exited caused by one of the running tasks)
Reason: Container killed by YARN for exceeding memory limits. 28.4 GB of 28 GB physical memory used.
```

Concrete pattern I have hit repeatedly: a user-behavior events table (~800 GB/day) joined to a sessions table on `session_id`. Bots and load-test traffic concentrate millions of events under a handful of session IDs. The p95 shuffle partition holds 40 rows; the top-10 partitions each hold 8M+ rows. In a 4,000-task join stage, 10 tasks run 40+ minutes while 3,990 finish in under 2 minutes. The executor owning a hot partition exhausts heap during the sort, spills, hits the GC overhead limit, fails the task, and Spark *retries it* — replaying the same 40 minutes.

Same pathology, different shape: `GROUP BY user_id` on a social platform, order counts by merchant in a marketplace, click counts by `campaign_id` in ad-tech. Whenever a small number of keys dominates the distribution, one reducer task inherits the whole mountain.

## Root cause

Spark routes shuffle rows with `partitionId = hash(key) % numPartitions`. That is deterministic: every row with the same key lands in the same partition, regardless of how many there are. With 200M rows under `"bot_session_42"` and `numPartitions = 400`, all 200M rows go to partition `hash("bot_session_42") % 400 = 17`. Partition 17 gets 200M rows; the average partition gets 100K. A Spark *task* maps 1:1 to a partition and runs single-threaded inside one JVM — there is no parallelism *within* a partition, so that one task does 2,000× the work of its peers.

```mermaid
flowchart LR
    A[Shuffle write] --> B["hash(key) % 400"]
    B --> C["partition 0: 85K rows"]
    B --> D["partition 17: 200M rows ⚠️"]
    B --> E["partition 18: 92K rows"]
    D --> G["one task: 45 min, sort spills, OOM risk"]
    C --> H["normal tasks: ~90 s"]
    E --> H
```

Sort-merge join amplifies this. Both sides shuffle to the *same* partition count on the *same* key, so the hot key's rows from both sides co-locate. The task on partition 17 must sort and merge 200M left rows against the matching right rows in one JVM — Tungsten's `UnsafeExternalSorter` spills to disk once the sort buffer overflows `spark.executor.memory × spark.memory.fraction`, and disk-spill sort is an order of magnitude slower than in-heap.

Aggregation skew is subtly different. Map-side partial aggregation (the combiner) shrinks `SUM`/`COUNT` before the shuffle, so additive aggregates tolerate skew better. But `COUNT(DISTINCT)` cannot be partially aggregated — every distinct value for a key must arrive at one reducer for exact dedup, so the hot key's full value set lands on one task.

For the engine-level mechanics — why AQE can rewrite the plan mid-flight from `MapOutputStatistics`, and why Catalyst's one-shot cost-based plan can't see runtime skew — see the [Data Skew Handling chapter](../../../data-engineering-playbook/spark-internals/skew-handling/README.md) and the [AQE chapter](../../../data-engineering-playbook/spark-internals/aqe/README.md) in the Data Engineering Playbook.

## Detection

### Spark UI — Stages tab (primary signal)

| Indicator | What you see | Meaning |
|---|---|---|
| Max task duration ≫ median | p50 = 1 min, p75 = 1 min, Max = 38 min | Classic skew signature |
| Task input-size distribution | Long right tail in the Summary Metrics row | Unequal partition sizes |
| `Shuffle Spill (Disk)` > 0 | Column populated for one/few tasks | Hot partition exceeded execution memory |
| GC time per task | One task shows 15s+ GC | Heap pressure from an oversized partition |

The fastest read: open the stage, look at the **Summary Metrics** table. If the `Max` column for Duration or Shuffle Read Size is 20–50× the `75th percentile`, you have skew. A balanced stage has Max within ~2× of the median.

### SQL tab and physical plan

Look for `SortMergeJoin` nodes. After AQE acts, a healthy skew-handled plan shows `AQEShuffleRead` nodes annotated `skewed=true` with a split count. Absence of that annotation on a known-skewed join means AQE didn't trip its thresholds — investigate.

### Driver / executor log signatures

```
# Straggler warning — a single task is carrying an outsized partition
WARN TaskSetManager: Stage 5 contains a task of very large size (1234567 KB).

# Tungsten sort spilling — the hot partition blew past execution memory
INFO UnsafeExternalSorter: Thread 47 spilling sort data of 4.5 GB to disk (4 times so far)

# AQE skew detection fired (this is what you WANT to see)
INFO OptimizeSkewedJoin: number of skewed partitions: left 6, right 0
```

### Programmatic detection (run pre-deploy or in CI)

```python
from pyspark.sql import DataFrame, functions as F


def detect_skew(df: DataFrame, key_col: str, sample_fraction: float = 0.01,
                top_n: int = 20, skew_ratio_threshold: float = 5.0) -> dict:
    """Sample key frequencies and flag skew. Returns hot keys + a recommendation."""
    freq = (df.sample(fraction=sample_fraction, seed=42)
              .groupBy(key_col).count())

    stats = freq.agg(
        F.percentile_approx("count", 0.5).alias("p50"),
        F.percentile_approx("count", 0.99).alias("p99"),
        F.max("count").alias("max_count"),
        F.mean("count").alias("mean_count"),
    ).collect()[0]

    skew_ratio = stats["max_count"] / max(stats["mean_count"], 1)
    hot_keys = [(r[key_col], r["count"]) for r in
                freq.orderBy(F.desc("count")).limit(top_n).collect()]

    return {
        "is_skewed": skew_ratio >= skew_ratio_threshold,
        "skew_ratio": round(skew_ratio, 1),
        "p50": stats["p50"], "p99": stats["p99"], "max_count": stats["max_count"],
        "hot_keys": hot_keys,
        "recommendation": ("AQE skew join" if skew_ratio < 50
                           else "Manual salting — AQE thresholds rarely cover 50x+ skew"),
    }
```

## Optimization

### 1. AQE skew join (Spark 3.0+, zero code change) — try this first

AQE reads `MapOutputStatistics` after the shuffle-map stage, finds oversized partitions, splits each into sub-partitions, and replicates the matching probe-side partition for each split.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# A partition is "skewed" only when BOTH hold:
#   size > skewedPartitionFactor × median partition size   (default 5.0)
#   size > skewedPartitionThresholdInBytes                 (default 256 MB)
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "67108864")  # 64 MB

result = events_df.join(sessions_df, on="session_id", how="inner")  # plan rewritten at runtime
```

Limits: works for `SortMergeJoin` only — not broadcast joins (which don't have the problem) and historically not for the full-outer case. Both threshold conditions must be met, so a hot partition that is 100× the median but only 200 MB will *not* be split under defaults. The threshold is in bytes, not rows — a partition with 200M skinny rows can stay under 256 MB and slip through.

### 2. Key salting (when AQE isn't enough — extreme skew, or non-SMJ paths)

Spread a hot key across `N` buckets by appending a random salt, then explode the build side so every salt finds its match.

```python
def salt_skewed_join(left, right, key, num_salts=50, how="inner"):
    """Rule of thumb: num_salts ≈ ceil(sqrt(skew_ratio)). Build side grows num_salts×."""
    salted_left = (left
        .withColumn("_salt", (F.rand(seed=42) * num_salts).cast("int"))
        .withColumn("_k", F.concat_ws("||", F.col(key), F.col("_salt"))))
    salted_right = (right
        .withColumn("_salt", F.explode(F.array(*[F.lit(s) for s in range(num_salts)])))
        .withColumn("_k", F.concat_ws("||", F.col(key), F.col("_salt"))).drop("_salt"))
    return salted_left.join(salted_right, on="_k", how=how).drop("_salt", "_k")
```

Salt only the hot keys — cold keys take a normal join, so the build side only fans out for the few keys that need it:

```python
def adaptive_salt_join(left, right, key, hot_keys, num_salts=50, how="left"):
    hot = F.col(key).cast("string").isin([str(k) for k, _ in hot_keys])
    cold_result = left.filter(~hot).join(right, on=key, how=how)
    hot_result = salt_skewed_join(left.filter(hot), right, key, num_salts, how)
    return cold_result.unionByName(hot_result, allowMissingColumns=True)
```

### 3. Pre-aggregate before the join

If the downstream only needs session-grain facts, collapse 200M events to ~2M session rows *before* the join touches the network. Each `session_id` then appears once on both sides — the skew evaporates.

```python
session_summary = (events.groupBy("session_id").agg(
    F.count("event_id").alias("event_count"),
    F.sum("revenue_usd").alias("session_revenue"),
    F.max("event_ts").alias("session_end")))
result = session_summary.join(sessions, on="session_id", how="left")
```

### 4. Null-key isolation

`NULL` keys all hash to the same bucket and never match in an equi-join, so they manufacture a giant useless partition. Split them out:

```python
keyed = fact.filter(F.col(key).isNotNull()).join(dim, on=key, how="left")
nulls = fact.filter(F.col(key).isNull())  # union back with null dim columns
result = keyed.unionByName(nulls, allowMissingColumns=True)
```

A flood of null join keys is almost always an upstream data-quality bug — fix the source, don't just route around it.

### 5. `COUNT(DISTINCT)` skew → HyperLogLog

`approx_count_distinct` aggregates HLL sketches per partition and merges them, so no single reducer inherits a key's full value set.

```python
df.groupBy("campaign_id").agg(F.approx_count_distinct("user_id", rsd=0.01).alias("uniques"))
# rsd=0.01 → ~1% relative std error. Fine for dashboards; not for billing.
```

## Benchmark (representative)

Production join on `session_id`: 800 GB events × 12 GB sessions, 3,000 shuffle partitions, Databricks DBR 13.3 (Spark 3.4), 32× r5.4xlarge executors. Skew ratio ~2,000× (top key ≈ 200M rows vs ~100K mean).

| Metric | No fix | AQE skew join | Targeted salting (50) |
|---|---|---|---|
| Stage wall-clock | 48 min | 14 min | 9 min |
| Max task duration | 44 min | 7 min | 3.2 min |
| Median task duration | 55 s | 50 s | 48 s |
| p99 task duration | 41 min | 6 min | 3.0 min |
| Shuffle spill (disk) | 180 GB | 8 GB | 0 GB |
| Shuffle write (total) | 920 GB | 920 GB | 1.6 TB (+74%) |
| Executor OOM failures | 3 | 0 | 0 |
| DBU cost / run | $61 | $18 | $14 |

Assumptions: cluster, partition count, and data volume held constant across runs; cost from Databricks DBU billing at on-demand rate; salting fanned out only the top-20 hot keys. AQE alone cut cost ~70% with zero code change — worth confirming it's exhausted before reaching for salting. Salting won the remaining 5 minutes but paid for it in shuffle write.

## Tradeoffs

| Strategy | Benefit | Cost / limitation | Revert path |
|---|---|---|---|
| AQE skew join | Zero code change, runtime-dynamic | SMJ only; both byte+factor thresholds must trip | Flip `skewJoin.enabled=false` |
| Targeted salting | Beats AQE on extreme skew | Build side grows `num_salts×`; +driver/shuffle pressure; must know hot keys | Delete salt columns, revert to plain join |
| Full salting | Distributes every key | Build side fans out for *all* keys — large shuffle | Same as above |
| Pre-aggregation | Removes row-level skew entirely | Only works if downstream wants the coarser grain | Drop the pre-agg step |
| Null isolation | Kills the null partition | Schema-alignment glue in the union | Remove the union branch |
| HLL distinct | No dedup shuffle | Approximate (0.5–2% error) | Switch back to exact `countDistinct` |

Salting is the one to be deliberate about: it adds code that drifts, and the `num_salts` constant becomes wrong as the distribution shifts. Prefer AQE unless a benchmark proves it leaves real time on the table. When you do salt, validate that `num_salts × build_side_size` fits in execution memory before shipping.

## Production guidance

- **Gate it on detection, not vibes.** Run `detect_skew()` on join/group keys in CI on a sample; treat skew ratio > 10× as a signal to act, not an automatic salt.
- **Set fleet defaults, override per-job.** Ship `spark.sql.adaptive.enabled=true` and `skewJoin.enabled=true` cluster-wide. Lower `skewedPartitionFactor` to 3 and threshold to 64 MB only for jobs with confirmed moderate skew — tightening fleet-wide over-splits balanced stages and adds task overhead.
- **Monitor the regression that matters.** Alert on `max_task_duration / median_task_duration > 10` per stage (scrape from the Spark event log / listener bus). This catches new skew when a partner's data distribution shifts, before it becomes an SLA page.
- **Confirm the fix engaged.** After enabling AQE skew join, verify `AQEShuffleRead skewed=true` appears in the SQL DAG and `OptimizeSkewedJoin` logs a non-zero skewed-partition count. No annotation = thresholds didn't trip = you fixed nothing.
- **Regression-guard salting.** Assert salted join row count equals the un-salted reference count — an off-by-one in the salt explode silently drops or duplicates rows.
- **Treat synthetic-traffic skew as a filter problem.** Bot/load-test keys are noise; filter them before the join rather than paying to redistribute garbage through the whole pipeline.

## Code example

End-to-end: detect, decide, and apply the cheapest sufficient fix.

```python
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
    .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "67108864")
    .getOrCreate())

events = spark.read.table("prod.user_events")        # ~800 GB/day
sessions = spark.read.table("prod.sessions")         # ~12 GB

report = detect_skew(events, "session_id", sample_fraction=0.02)
print(f"skew_ratio={report['skew_ratio']}  hot={report['hot_keys'][:3]}")

if not report["is_skewed"]:
    result = events.join(sessions, on="session_id", how="left")        # plain SMJ
elif report["skew_ratio"] < 50:
    result = events.join(sessions, on="session_id", how="left")        # let AQE split it
else:
    # extreme skew — AQE thresholds won't cover it; salt only the hot keys
    result = adaptive_salt_join(events, sessions, "session_id",
                                hot_keys=report["hot_keys"], num_salts=64, how="left")

# regression guard: salting must not change cardinality
assert result.count() == events.count(), "row count drift — check salt explode"

(result.write.mode("overwrite")
       .partitionBy("event_date")
       .saveAsTable("prod.enriched_events"))
```

## Related topics

- [Broadcast Joins](../broadcast-joins/README.md) — if the build side fits in memory, broadcasting sidesteps the shuffle and the skew with it
- [Adaptive Query Execution](../aqe/README.md) — the runtime machinery behind skew-partition splitting
- [Shuffle Optimization](../shuffle-optimization/README.md) — tuning `spark.sql.shuffle.partitions` to keep per-partition size sane
- [Partitioning](../partitioning/README.md) — write-time strategies that stop skew from forming upstream
