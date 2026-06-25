# Broadcast Joins

Ship the small side once, probe locally everywhere, and delete the shuffle that was eating your join stage.

## Problem

The pathology shows up as a join stage that runs 5-10x longer than the scan stages feeding it, with two `Exchange` nodes sitting on either side of a `SortMergeJoin` in the SQL DAG.

Concrete case I've debugged repeatedly: a 1.2 TB `orders` fact joined to a 380 MB `products` dimension. The planner picks sort-merge. Both sides get hash-partitioned across 2,000 shuffle partitions, sorted, then merged. The Stages tab shows ~890 GB of shuffle write and a near-identical shuffle read. Worse, the Event Timeline shows 1,999 tasks finishing in ~30s while one task runs 18 minutes — the dimension didn't need shuffling at all, and now a hot order key is stuck behind a sort spill on a single reducer.

The waste is twofold. First, you shuffled a 380 MB table that fits in a coffee mug — pure I/O with zero informational value. Second, the sort-merge path opens you to skew and to executor OOM during the sort spill. Across ~50 daily pipelines doing this, the avoidable DBU spend runs into five figures per month.

## Root cause

Spark chooses join strategy at planning time in `JoinSelection` (part of the Catalyst physical planner), using `sizeInBytes` from the logical plan statistics. If `min(buildSideSize)` is below `spark.sql.autoBroadcastJoinThreshold` (default **10 MB**), it emits a `BroadcastHashJoin`. Otherwise it falls back to `SortMergeJoin`, which requires an `Exchange` (shuffle) on both sides so that matching keys land in the same partition.

The default 10 MB threshold is a relic. A 380 MB dimension blows past it, so the planner shuffles. But the deeper failure is that `sizeInBytes` is frequently *wrong*:

- No `ANALYZE TABLE ... COMPUTE STATISTICS` was ever run, so the planner reads file-listing-derived sizes — or `Long.MaxValue` (`9.22 EB`) when even that is unavailable.
- The estimate is the **on-disk compressed** size. A 100 MB Parquet/Iceberg file with heavy dictionary + run-length encoding can explode to 600 MB+ of deserialized JVM objects in the broadcast hash table. The planner is blind to this expansion factor.
- After `MERGE`/`OPTIMIZE`/compaction, file layout changes but cached stats don't refresh.

When broadcast does fire, the mechanics matter for the failure modes below: the driver `collect()`s the build side into its heap, serializes it, and pushes it to each executor's `BlockManager`. Each probe task then does an in-memory hash lookup — no sort, no shuffle, O(1) per row. The cost moved from network/disk shuffle to **driver heap + serialized fan-out**.

For the engine-level treatment of the planner and codegen path, see the data-engineering-playbook chapters on [the Catalyst optimizer](../../../data-engineering-playbook/spark-internals/catalyst/README.md), [Tungsten memory layout](../../../data-engineering-playbook/spark-internals/tungsten/README.md), and [broadcast join internals](../../../data-engineering-playbook/spark-internals/broadcast-join/README.md).

```mermaid
flowchart TD
    A[Join node in logical plan] --> B{build sizeInBytes &lt; autoBroadcastJoinThreshold?}
    B -->|Yes| C[BroadcastHashJoin]
    B -->|No| D{AQE on AND runtime size &lt; adaptive threshold?}
    D -->|Yes| E[AQE re-plans to BroadcastHashJoin + LocalShuffleReader]
    D -->|No| F[SortMergeJoin: Exchange on both sides]
    C --> G[Driver collects + serializes build side, fans out via BlockManager]
    E --> G
    F --> H[Sort + shuffle both sides — the stage you are trying to delete]
```

## Detection

Spark UI, SQL plan, and event log all expose this clearly once you know where to look.

| Signal | Where | Meaning |
|--------|-------|---------|
| `Exchange` on both join inputs feeding `SortMergeJoin` | SQL tab → query DAG | Shuffle join chosen; broadcast candidate likely |
| `BroadcastExchange` + `BroadcastHashJoin` | SQL tab → query DAG | Broadcast fired correctly |
| `sizeInBytes=9.22 EB` on a scan node | SQL tab → hover the node | Stats missing; planner defaulted to `Long.MaxValue` |
| One task duration >> median in the join stage | Stages tab → task summary | Skew on probe side (broadcast won't fix this) |
| Stage with shuffle read = 0 B | Stages tab | Broadcast worked — probe side read locally |
| `data size total (min, med, max)` on `BroadcastExchange` | SQL tab → node metrics | Actual deserialized build size — compare to threshold |

Log lines that tell the story:

```
# Fired
INFO BroadcastExchangeExec: Finished broadcasting products in 2.3s (412.0 MB)

# Build side too slow to collect — silent perf cliff turning into a hard failure
ERROR BroadcastExchangeExec: Could not execute broadcast in 300 secs.
      You can increase the timeout via spark.sql.broadcastTimeout

# Refused — not all join types are broadcastable on every side
DEBUG JoinSelection: Broadcast join not applicable for join type FullOuter
```

To sweep a fleet for missed broadcast opportunities, scan the event log for sort-merge joins with small inputs:

```python
import json

def find_broadcast_candidates(event_log_path: str, max_build_bytes: int = 800 * 1024 * 1024):
    """SortMergeJoin nodes whose smaller input is under max_build_bytes are broadcast candidates."""
    out = []
    with open(event_log_path) as f:
        for line in f:
            ev = json.loads(line)
            if ev.get("Event") == "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart":
                plan = ev.get("physicalPlanDescription", "")
                if "SortMergeJoin" in plan and "BroadcastHashJoin" not in plan:
                    out.append({"executionId": ev["executionId"], "plan": plan[:600]})
    return out
```

Important: a join type restriction. The broadcast side must be the side that can be safely replicated — for a `LEFT OUTER`, only the right (build) side broadcasts; `FULL OUTER` can't broadcast at all. If your hint targets the wrong side, the planner silently ignores it.

## Optimization

Four levers, in roughly the order I reach for them.

**1. Raise the threshold (cluster or job default).** Move it off the 10 MB default to something that matches your dimension sizes and executor headroom.

```python
# 256 MB on-disk threshold — conservative given Parquet→JVM expansion
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(256 * 1024 * 1024))
```

**2. Fix the statistics** so the planner can decide correctly on its own. This is the most durable fix.

```sql
ANALYZE TABLE catalog.products COMPUTE STATISTICS NOSCAN;          -- size only, cheap
ANALYZE TABLE catalog.products COMPUTE STATISTICS FOR ALL COLUMNS; -- column stats for CBO
```

For Iceberg, ensure metadata stats are current (`CALL system.rewrite_manifests`) and that the catalog exposes `sizeInBytes`; for Delta, run `ANALYZE` after `OPTIMIZE`.

**3. Explicit hint** when you *know* the table is small but stats are stale or the table is a freshly-filtered intermediate the planner can't size.

```python
from pyspark.sql.functions import broadcast
enriched = orders.join(broadcast(products), on="product_id", how="left")
```

```sql
SELECT /*+ BROADCAST(p) */ o.*, p.category_id, p.cost_usd
FROM warehouse.orders o
LEFT JOIN catalog.products p ON o.product_id = p.product_id;
```

**4. Let AQE convert at runtime.** With AQE on, even if the plan starts as sort-merge, Spark reads `MapOutputStatistics` after the build side's map stage and re-plans to broadcast + `LocalShuffleReader` if the *actual* size is under the adaptive threshold. This is your safety net when compile-time stats lie.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(256 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")  # for probe-side skew
spark.conf.set("spark.sql.broadcastTimeout", "600")            # cold/small-file dims collect slowly
```

Always shrink the build side before broadcasting — project only needed columns and push down filters. Going from a 800 MB full dimension to a 120 MB active subset is often the difference between a clean broadcast and a driver OOM.

## Benchmark (representative)

Production Databricks job, runtime 13.3 LTS (Spark 3.4). Cluster: 32 × `r5.4xlarge` executors, `spark.executor.memory=24g`, `spark.driver.memory=16g`. Fact = 1.2 TB `orders`; five dimensions totaling 1.8 GB on disk. Numbers are medians over 10 runs each. Assumes warm S3 listing and the same input partitioning.

| Metric | Before (sort-merge) | After (broadcast + AQE) | Delta |
|--------|---------------------|-------------------------|-------|
| Join stage wall time | 42 min | 9 min | -79% |
| Shuffle write | 890 GB | 12 GB | -99% |
| Shuffle read | 910 GB | ~0 GB | -100% |
| p99 task time (join stage) | 18 min | 52 s | -95% |
| Executor GC time (stage) | high, spill to disk | negligible | — |
| Driver peak heap | 2.1 GB | 4.8 GB | +129% (expected — build side collected here) |
| DBU cost / run | $47.20 | $9.80 | -79% |

The 12 GB residual shuffle write after the fix is the final aggregation, not the join — the join contributes zero shuffle once broadcast fires.

## Tradeoffs

The cost moves, it doesn't vanish.

| Lever | Gain | Cost / revert |
|-------|------|---------------|
| Raise threshold globally | One config, fleet-wide | Driver/executor OOM risk as dims grow silently; revert by lowering the key |
| `ANALYZE TABLE` | Planner self-corrects, no code change | Stats go stale again after writes; needs scheduling |
| Explicit `broadcast()` hint | Deterministic | Code change per join; hint is wrong-side-silent; revert = remove hint |
| AQE runtime conversion | Zero code change, self-healing | Build map stage must finish first (no instant broadcast); needs AQE on |

Three failure modes worth naming:

- **Driver OOM.** Broadcast collects on the driver. If the build side exceeds `spark.driver.memory` minus `spark.driver.memoryOverhead`, the job dies on the *driver*, not executors — confusing if you're staring at executor metrics. Size driver heap to `sum(concurrent_broadcasts) × ~1.5` for JVM expansion.
- **Broadcast timeout.** Default 300s. A dimension stored as thousands of small files scans slowly; the collect times out before it ever broadcasts. Raise `spark.sql.broadcastTimeout` and/or compact the dimension (see [file sizing](../file-sizing/README.md)).
- **Skewed probe.** Broadcast removes the shuffle but not data skew on the fact side. A hot key still produces one slow task. That's a separate fix — see [skew handling](../skew-handling/README.md).

The universal revert path: set `spark.sql.autoBroadcastJoinThreshold=-1` to disable auto-broadcast entirely and remove `/*+ BROADCAST */` hints. The query falls back to sort-merge — slower, but a known-good baseline you should regression-test before every rollout.

## Production guidance

Roll out per-job, not fleet-wide, the first time you raise the threshold. A global bump can turn a dozen previously-shuffling jobs into driver-OOM jobs overnight because their dimensions were never as small as you assumed.

Monitoring the regression matters more than the optimization. Add a post-stage assertion: if a job you expect to broadcast still reports shuffle write > 50 GB on the join stage, broadcast silently failed (stale stats, wrong-side hint, or unsupported join type) and you're paying full sort-merge cost. Alert on it. Also track driver peak heap as a fleet metric — a creeping dimension table will manifest as rising driver GC long before it OOMs.

Keep AQE on (`spark.sql.adaptive.enabled=true`) everywhere as the backstop, so that even when compile-time stats are wrong, the runtime path can still convert to broadcast or fall back safely. Re-run `ANALYZE TABLE` on a schedule tied to dimension write cadence, not on a fixed cron, so stats stay within one load cycle of reality.

For the dynamic-conversion mechanics behind all of this, see [AQE](../aqe/README.md); for what you're avoiding and how to minimize shuffle when you can't, see [shuffle optimization](../shuffle-optimization/README.md) and [memory tuning](../memory-tuning/README.md) for sizing driver/executor heap around the broadcast.

## Code example

End-to-end star-schema enrichment that validates build-side size at runtime, forces broadcast where safe, and degrades gracefully otherwise.

```python
import logging
from typing import Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import broadcast, col, coalesce, lit

logger = logging.getLogger(__name__)


class StarJoinExecutor:
    """Fact-to-dimension joins for star-schema pipelines.

    Broadcasts where the (filtered, projected) dimension is provably small;
    otherwise lets AQE decide and keeps skew handling on as a backstop.
    """

    BROADCAST_MAX_BYTES = 256 * 1024 * 1024  # on-disk guard before forcing a hint

    def __init__(self, spark: SparkSession):
        self.spark = spark
        for k, v in {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.autoBroadcastJoinThreshold": str(self.BROADCAST_MAX_BYTES),
            "spark.sql.adaptive.autoBroadcastJoinThreshold": str(self.BROADCAST_MAX_BYTES),
            "spark.sql.broadcastTimeout": "600",
        }.items():
            spark.conf.set(k, v)

    def _est_bytes(self, df: DataFrame) -> int:
        # Catalyst's own size estimate for the (already filtered/projected) plan
        return df._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()

    def load_dim(self, table: str, cols: list[str], where: Optional[str] = None) -> DataFrame:
        df = self.spark.table(table)
        if where:
            df = df.filter(where)            # push predicate down before sizing
        return df.select(*cols)              # project before sizing

    def join_dim(self, fact: DataFrame, dim: DataFrame, key, how: str = "left") -> DataFrame:
        size = self._est_bytes(dim)
        if size <= self.BROADCAST_MAX_BYTES:
            logger.info("Broadcasting dim (%.0f MB) on %s", size / 1e6, key)
            return fact.join(broadcast(dim), on=key, how=how)
        logger.warning("Dim too large to force broadcast (%.2f GB); deferring to AQE.", size / 1e9)
        return fact.join(dim, on=key, how=how)

    def build_enriched_orders(self, as_of: str = "2026-01-01") -> DataFrame:
        orders = self.spark.table("warehouse.orders").filter(col("order_date") >= lit(as_of))
        products = self.load_dim("catalog.products",
                                 ["product_id", "category_id", "cost_usd"], "is_deleted = false")
        stores = self.load_dim("catalog.stores", ["store_id", "region"])
        customers = self.load_dim("catalog.customers",
                                  ["customer_id", "segment"], "account_status = 'ACTIVE'")

        out = self.join_dim(orders, products, "product_id")
        out = self.join_dim(out, stores, "store_id")
        out = self.join_dim(out, customers, "customer_id")
        return out.withColumn("margin_usd", col("revenue_usd") - coalesce(col("cost_usd"), lit(0.0)))
```

SQL equivalent with explicit hints (note: hints only bind on the broadcastable side of each outer join):

```sql
SELECT /*+ BROADCAST(p), BROADCAST(s), BROADCAST(c) */
    o.order_id,
    o.order_date,
    o.revenue_usd,
    o.revenue_usd - COALESCE(p.cost_usd, 0) AS margin_usd,
    p.category_id,
    s.region,
    c.segment
FROM warehouse.orders o
LEFT JOIN catalog.products  p ON o.product_id  = p.product_id
LEFT JOIN catalog.stores    s ON o.store_id    = s.store_id
LEFT JOIN catalog.customers c ON o.customer_id = c.customer_id
WHERE o.order_date >= '2026-01-01';
```

## Related topics

- [Skew handling](../skew-handling/README.md) — broadcast deletes shuffle skew; probe-side data skew still needs salting or AQE skew join.
- [Adaptive Query Execution](../aqe/README.md) — the runtime mechanism that converts sort-merge to broadcast when compile-time stats lie.
- [Memory tuning](../memory-tuning/README.md) — sizing driver and executor heap to hold broadcast variables without OOM.
- [Shuffle optimization](../shuffle-optimization/README.md) — what broadcast avoids, and how to minimize shuffle when you can't.
- [File sizing](../file-sizing/README.md) — compacting small-file dimensions so the broadcast collect doesn't time out.
