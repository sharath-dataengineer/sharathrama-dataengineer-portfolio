# Shuffle Optimization

Shuffle is the most expensive thing Spark does and the first place a TB-scale job's critical path goes to die — this is how to find it, shrink it, and where possible delete it.

## Problem

You ship an aggregation over a 1.2 TB fact table — `groupBy(campaign_id, event_date).agg(sum, count)` — and the job that used to finish in 18 minutes now takes 52. Nothing in the business logic changed; data volume crept up ~30% over a quarter. In the Spark UI the timeline is dominated by a single stage whose **Shuffle Write = 890 GB** and **Shuffle Spill (Disk) = 240 GB**. The stage has 200 tasks; the slowest task runs 9 minutes while the median runs 40 seconds. Executors log:

```
ExternalSorter: Thread 87 spilling in-memory map of 1894.3 MB to disk (12 times so far)
ShuffleBlockFetcherIterator: Started 199 remote fetches in 4521 ms
```

The complementary failure is the opposite extreme: someone sets `spark.sql.shuffle.partitions = 4000` "to be safe," the post-shuffle data is only 60 GB, and now you have 4,000 tasks of ~15 MB each. The stage spends more wall-clock in scheduler latency, task deserialization, and shuffle-block bookkeeping than in actual computation, and S3 fills with tens of thousands of tiny shuffle-output files. Both pathologies present as "the join/aggregation stage is slow," and both are shuffle problems.

## Root cause

A shuffle exists because the operation needs rows that hash to the same key co-located on one executor: joins, `groupBy`, `distinct`, `repartition`, window functions, and global sorts all force one. The map side serializes rows into per-partition buckets, sorts by partition id, and writes one `.data` + one `.index` file per map task to local disk. The reduce side fetches its partition's blocks over the network from every map output and merges them.

Three engine-level facts drive every optimization below:

- **Partition count sets task granularity, not data volume.** `spark.sql.shuffle.partitions` is a static value baked into the plan by Catalyst before any data moves. Too few partitions → each reduce task gets a multi-GB slice that overflows `ExecutionMemory` and spills to disk (the 240 GB spill above). Too many → per-task fixed overhead dominates. The optimizer cannot know the right number because it plans against statistics that are stale or absent — which is exactly the gap [AQE](../aqe/README.md) closes by re-planning against real `MapOutputStatistics`. See the [AQE chapter](../../../data-engineering-playbook/spark-internals/aqe/README.md) in the Data Engineering Playbook for the re-optimization mechanics.
- **Shuffle bytes are serialized-row bytes.** Tungsten's `UnsafeRow` keeps rows in off-heap binary form so no Java-object serialization happens, but the shuffle still writes every selected column for every row. Carrying 80 columns through a shuffle when 5 survive the aggregation is a 16× tax you pay in network and disk. See [Tungsten](../../../data-engineering-playbook/spark-internals/tungsten/README.md) for why the binary format matters.
- **`COUNT(DISTINCT)` defeats map-side combine.** A partial aggregate (combiner) for `SUM`/`COUNT` collapses each partition to one row per key before the shuffle. `COUNT(DISTINCT user_id)` cannot — the combiner would have to forward every distinct value to stay correct — so 100M raw `user_id` strings cross the network instead of a handful of partial counts.

```mermaid
sequenceDiagram
    participant M as Map task (Exec A)
    participant D as Local disk (Exec A)
    participant BM as Block manager
    participant R as Reduce task (Exec B)
    M->>D: write .data + .index (rows bucketed by hash(key) % R)
    M->>BM: register block locations
    R->>BM: where are partition-P blocks?
    BM-->>R: Exec A (+ every other map output)
    R->>D: HTTP fetch P's blocks from all maps
    R->>R: merge-sort, spill if > execution memory
```

## Detection

Open the slow stage in the Spark UI and read these in order:

| Signal | Where | What it means |
|---|---|---|
| Shuffle Write > ~100 GB | Stage detail summary | Optimization candidate; quantify before tuning |
| Shuffle Spill (Disk) > 0 | Stage detail / task table | Reduce partitions too large for execution memory — primary cause of long tail |
| Shuffle Read ≫ Shuffle Write | Compare stages | Data amplification — skew or an accidental cartesian/exploding join |
| Max task time ≫ median (e.g. 9 min vs 40 s) | Task table, "Duration" column | Skew, not partition count — go to [skew handling](../skew-handling/README.md) first |
| Fetch Wait Time > 30% of task time | Task metrics | Network / shuffle-service bound, often too many tiny remote blocks |
| `Exchange` nodes in the plan | SQL tab → query DAG | Each `Exchange hashpartitioning(...)` is one shuffle; count them |

In the SQL plan, `df.explain("formatted")` surfaces every shuffle as an `Exchange` node, and AQE rewrites show as `AQEShuffleRead coalesced` / `skewed`. From the event log (`spark.eventLog.enabled=true`) the per-task fields `shuffleWriteMetrics.bytesWritten`, `shuffleReadMetrics.remoteBytesRead`, `fetchWaitTime`, and `diskBytesSpilled` are the ground truth — scrape them via the REST API `GET /api/v1/applications/{appId}/stages/{stageId}` rather than eyeballing the UI when comparing runs.

```python
def count_shuffles(df, label: str = "") -> int:
    plan = df._jdf.queryExecution().executedPlan().toString()
    n = plan.count("Exchange")
    print(f"[{label}] Exchange (shuffle) nodes: {n}")
    return n
```

## Optimization

Apply in order of leverage — cheapest, lowest-risk first.

**1. Let AQE coalesce (zero code change).** Set a deliberately high static partition count and let AQE merge small post-shuffle partitions down using measured sizes. This single change took the benchmark stage from 48 → 22 min.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "4000")              # start high; AQE coalesces down
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionNum", "16")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")       # split skewed reduce partitions
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")
```

**2. Prune and downcast before the shuffle.** Select only surviving columns and narrow types so each shuffled row is smaller. On the wide fact table this cut Shuffle Write 890 → 280 GB.

```python
pruned = wide.select("campaign_id", "event_date", "revenue_usd", "event_id")
```

**3. Eliminate the shuffle entirely with broadcast or bucketing.** If one side fits in memory, a [broadcast join](../broadcast-joins/README.md) removes the shuffle outright (`spark.sql.autoBroadcastJoinThreshold`, default 10 MB; raise to `64m`–`100m` for dimension tables). For two large tables joined repeatedly on the same key, pre-[bucket](../bucketing/README.md) both on that key with identical bucket counts so the join plan has no `Exchange` at all.

```python
df.write.format("parquet").mode("overwrite") \
  .bucketBy(256, "customer_id").sortBy("customer_id").saveAsTable("warehouse.orders_bucketed")
```

**4. Kill the dedup shuffle.** Replace exact `COUNT(DISTINCT)` on high-cardinality columns with HyperLogLog when ~0.5–2% error is acceptable; each partition computes a sketch and only sketches merge.

```python
from pyspark.sql import functions as F
df.groupBy("campaign_id").agg(F.approx_count_distinct("user_id", rsd=0.01).alias("dau"))
```

**5. Tune the shuffle transport** for genuinely shuffle-heavy fleets:

```properties
spark.shuffle.compress=true
spark.io.compression.codec=lz4        # fast; zstd if network-bound and CPU spare
spark.shuffle.file.buffer=1m          # default 32k causes thousands of tiny OS writes per map task
spark.reducer.maxSizeInFlight=96m     # default 48m
spark.shuffle.io.maxRetries=10        # ride out transient S3/HDFS fetch failures
spark.shuffle.io.retryWait=5s
```

## Benchmark (representative)

Workload: 1.2 TB fact table, `groupBy(campaign_id, event_date)` with `sum`/`count`/`countDistinct(user_id)`. 80× r5.4xlarge executors, Spark 3.5, S3A. Numbers are medians over 5 runs; treat as directional, not portable — your row width, key cardinality, and network bandwidth move them substantially.

| Change | Shuffle Write | Disk Spill | Stage runtime | Reduce tasks | Est. cost/run |
|---|---|---|---|---|---|
| Baseline, `shuffle.partitions=200` | 890 GB | 240 GB | 52 min | 200 | $41 |
| `shuffle.partitions=4000`, no AQE | 890 GB | 0 GB | 48 min | 4,000 | $38 |
| + AQE coalesce (4000 → 412) | 890 GB | 0 GB | 22 min | 412 | $17 |
| + column pruning / downcast | 280 GB | 0 GB | 12 min | 412 | $9 |
| + HLL for `countDistinct` | 240 GB | 0 GB | 9 min | 412 | $7 |
| Bucketed join, shuffle removed | 0 GB | 0 GB | 6 min | 256 | $5 |

Cost assumes ~$0.79/hr effective on-demand r5.4xlarge across 80 nodes; spot or RIs shift absolute dollars but not the ratios. The headline: AQE alone is ~2.4× faster for free, and removing the shuffle is ~9× faster.

## Tradeoffs

| Optimization | Cost / risk | Revert path |
|---|---|---|
| AQE coalesce | Re-planning overhead per stage boundary; cannot *increase* partition count, so a too-low static value still spills | `spark.sql.adaptive.enabled=false` restores static planning |
| Column pruning | A later-added downstream column silently breaks; downcast can overflow if value range was misjudged | Re-add columns to the `select`; revert casts |
| Broadcast join | Driver collects the small side — too large blows the driver heap with `OOM: Java heap space` on `BroadcastExchange` | Lower `autoBroadcastJoinThreshold`; set to `-1` to disable |
| Bucketing | Write-time cost; bucket count is baked in, so changing it means rewriting the table; both sides must match exactly | Drop bucketing on write, fall back to shuffle join |
| HLL | Non-exact; unacceptable for billing/compliance counts | Switch back to `countDistinct` |
| `file.buffer=1m` | More per-task heap for write buffers (1m × cores) | Revert to default `32k` |

## Production guidance

- **Roll out AQE fleet-wide via cluster defaults, not per-job.** Set the adaptive configs in the cluster/template `spark-defaults.conf` so every job inherits them; per-job overrides become the exception you can grep for. AQE is safe by default in Spark 3.2+, but pin `advisoryPartitionSizeInBytes` so behavior is deterministic across job types.
- **Gate the regression you actually fear.** After column pruning or HLL changes, assert output schema and a row-count/aggregate-sum reconciliation against the prior run in CI before promotion — these are correctness changes wearing a performance costume.
- **Watch the right metric in production, not stage time.** Stage wall-clock is noisy with cluster contention. Alert on `diskBytesSpilled > 0` and `fetchWaitTime / executorRunTime > 0.3` on the heavy stage; both are leading indicators that the shuffle regressed before the SLA does. Wire these from the event log into your observability stack (see [observability/metrics](../../../data-engineering-playbook/observability/metrics/README.md)).
- **Bucketing is a fleet decision, not a job decision.** It only pays off when many jobs join the same key; coordinate bucket count across the teams that own producer and consumer tables, or you get the worst case — a write-time cost with no shuffle elimination because the counts mismatch.
- **Fix skew before partition count.** A long task tail with normal shuffle write is skew, not granularity; tuning `shuffle.partitions` won't help and AQE skew-join split is the right lever — see [skew handling](../skew-handling/README.md).

## Code example

End-to-end: prune early, pre-aggregate to shrink the shuffle, use HLL for the distinct, and write at a sane file size. AQE configs are assumed set at cluster level.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()

events = spark.table("warehouse.ad_events")          # ~1.2 TB, 80 columns

daily_campaign = (
    events
    # 1. prune before the shuffle — only these columns survive the aggregation
    .select("campaign_id", "event_date", "user_id", "revenue_usd", "event_id")
    # 2. downcast to shrink serialized rows
    .withColumn("campaign_id", F.col("campaign_id").cast("int"))
    # 3. aggregate — SUM/COUNT get map-side combine for free;
    #    approx_count_distinct ships HLL sketches instead of raw user_ids
    .groupBy("campaign_id", "event_date")
    .agg(
        F.count("event_id").alias("impressions"),
        F.sum("revenue_usd").alias("revenue_usd"),
        F.approx_count_distinct("user_id", rsd=0.01).alias("dau"),
    )
)

# Verify the plan: should show exactly ONE Exchange (the groupBy), AQEShuffleRead coalesced
daily_campaign.explain("formatted")

# 4. write at a target file size so the next reader doesn't inherit a small-files problem
(
    daily_campaign
    .repartition(64, "event_date")
    .sortWithinPartitions("campaign_id")
    .write.format("delta").mode("overwrite")
    .partitionBy("event_date")
    .option("maxRecordsPerFile", 2_000_000)
    .save("s3://warehouse/marts/daily_campaign")
)
```

## Related topics

- [Adaptive Query Execution](../aqe/README.md) — runtime coalescing and skew-join split, the highest-leverage shuffle lever
- [Skew Handling](../skew-handling/README.md) — fix the long task tail before touching partition count
- [Broadcast Joins](../broadcast-joins/README.md) — delete the shuffle when one side is small
- [Bucketing](../bucketing/README.md) — delete the shuffle for repeated joins on the same key
- [Memory Tuning](../memory-tuning/README.md) — shuffle buffers and spill share execution memory; size them together
- [File Sizing](../file-sizing/README.md) — repartition-on-write so the shuffle's output doesn't become the next job's problem
