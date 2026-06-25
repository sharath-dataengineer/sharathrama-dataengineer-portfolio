# Executor Tuning

Sizing the executor — cores, heap, overhead, and count — so that CPU, memory, and shuffle bandwidth are balanced against the job's actual partition shape instead of a copy-pasted cluster template.

## Problem

The cluster looks busy in the resource manager but the job is slow, and the symptom depends on which way the sizing is wrong.

- **Too many thin executors (1 core, 4 GB):** the Spark UI executor tab shows 400 executors but the shuffle stage takes 38 minutes. Each broadcast of a 1.5 GB dimension table is replicated 400 times across the network. Shuffle has 400 × 399 connection pairs. The driver's heartbeat and task-result handling saturate; you see `Dropped N SparkListenerEvents` and a flat-lined event timeline.
- **Too few fat executors (16 cores, 110 GB):** the executor tab shows GC time at 35-50% of task time. A single 110 GB heap means full GC pauses of 8-20 seconds; during them the executor is unresponsive and the driver logs `Executor heartbeat timed out after 125000 ms` followed by `ExecutorLostFailure`. Task retries cascade.
- **Right total resources, wrong cores-per-executor:** the Stages tab shows the longest task at 18 minutes while the median is 40 seconds. The cluster has 2,400 idle core-seconds per stage because partition count (200) does not divide evenly across `executor-cores × num-executors`, leaving a tail of straggler tasks holding the stage open.

All three burn money. A 100-node `r6gd.4xlarge` EMR cluster mis-sized for a nightly 1.2 TB join costs roughly $42/hr on-demand and runs 42 minutes when it should run 11 — about $22 of waste per run, $8K/year for one pipeline, multiplied across a fleet.

## Root cause

Executor sizing controls three independent resources, and the default templates optimize none of them for a specific workload.

1. **CPU parallelism.** Task slots = `spark.executor.cores × spark.executor.instances`. If slots ≫ partitions, cores sit idle. If slots ≪ partitions, tasks queue and the stage serializes. Tungsten's whole-stage codegen (`WholeStageCodegen` nodes in the plan) makes each task CPU-efficient, but only one task runs per core slot — codegen does not help an idle core.
2. **Memory per task.** The unified region (`spark.executor.memory` minus reserved) is shared by all concurrent tasks on an executor. With 16 cores, 16 sort/aggregate buffers compete for the same heap, forcing spill. With 1 core there's no contention but no parallelism either. See [memory-tuning](../memory-tuning/README.md) for the region math.
3. **Network fan-out.** Broadcast cost and shuffle connection count scale with executor *count*, not total cores. HDFS/S3 throughput per executor is also bounded, so more cores behind one S3 client can starve.

The deeper reason a single template fails: Catalyst plans the logical work, AQE coalesces shuffle partitions at runtime, but neither sizes the cluster. The executor shape is the one knob the engine cannot adjust for you. The internals of how the plan is partitioned across slots are covered in the [data-engineering-playbook spark-internals chapter](../../../data-engineering-playbook/spark-internals/partitioning/README.md).

```mermaid
flowchart LR
    Job["Workload\n1.2 TB join, 200 shuffle parts"] --> Shape{"Executor shape?"}
    Shape -->|"400 × (1c / 4g)"| Thin["Broadcast x400\nshuffle fan-out\ndriver overload"]
    Shape -->|"25 × (16c / 110g)"| Fat["full-GC pauses\nheartbeat timeouts\nspill contention"]
    Shape -->|"100 × (4c / 26g)"| Balanced["GC < 10%\neven task tail\nbounded fan-out"]
```

## Detection

| Signal | Where | What it means |
|--------|-------|---------------|
| GC Time / Task Time > 10% | Spark UI → Executors tab | Heap too large per executor, or storage region pinned by cache |
| Max task time ≫ median in a stage | Stages tab → task summary (75th vs Max) | Partition count not divisible by total slots → straggler tail |
| Many executors, low input/shuffle per task | Executors tab → Shuffle Read column | Too many thin executors; per-task overhead dominates |
| `ExecutorLostFailure ... heartbeat timed out` | driver stderr | Fat executor in long GC, or off-heap/overhead exhausted → YARN/k8s kill |
| `Container killed by YARN for exceeding memory limits. X GB of Y GB physical` | stderr | `spark.executor.memoryOverhead` too small for shuffle buffers / Python workers |
| Idle core-seconds high | Spark History event log, `executorRunTime` vs wall clock per stage | Under-parallelized; cores waiting on a few tasks |

Quick event-log check on a finished app (replace the path with your `spark.eventLog.dir`):

```bash
# Ratio of executor CPU time to wall-clock per stage — low ratio = idle cores
spark-submit --class org.apache.spark.deploy.history.HistoryServer ...
# or parse directly:
jq -r 'select(.Event=="SparkListenerTaskEnd")
       | [.["Stage ID"], .["Task Metrics"]["Executor Run Time"],
          .["Task Metrics"]["JVM GC Time"]] | @tsv' application_*.inprogress \
  | awk '{run[$1]+=$2; gc[$1]+=$3} END{for(s in run) printf "stage %s gc%%=%.1f\n", s, 100*gc[s]/run[s]}'
```

## Optimization

Start from the node, not from a habit. On a `r6gd.4xlarge` (16 vCPU, 128 GB), the proven balanced shape is **5 cores per executor** (keeps HDFS/S3 client throughput high without GC pain), leaving 1 core and ~8% memory for the OS and daemons.

```bash
# Per node: 16 vCPU, 128 GB. Reserve 1 core + ~8% memory.
# executors/node = floor((16-1) / 5) = 3
# mem/executor   = floor((128 * 0.92) / 3) = 39 GB total container
# split: heap vs overhead
spark-submit \
  --conf spark.executor.cores=5 \
  --conf spark.executor.memory=33g \
  --conf spark.executor.memoryOverhead=6g \      # ~15-18% for shuffle buffers, netty, Python
  --conf spark.executor.instances=297 \           # 99 nodes × 3 (1 node ~ driver)
  --conf spark.driver.memory=16g \
  --conf spark.driver.cores=4 \
  # let AQE fix partition count and skew so sizing doesn't have to
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=128m \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.sql.autoBroadcastJoinThreshold=64m \
  app.py
```

Prefer **dynamic allocation** for multi-tenant or bursty workloads so idle executors are released instead of holding cores hostage:

```bash
--conf spark.dynamicAllocation.enabled=true \
--conf spark.dynamicAllocation.minExecutors=20 \
--conf spark.dynamicAllocation.maxExecutors=300 \
--conf spark.dynamicAllocation.executorIdleTimeout=120s \
--conf spark.dynamicAllocation.shuffleTracking.enabled=true   # k8s, no external shuffle service
```

Rules I apply:

- **5 cores/executor** is the sweet spot for shuffle-heavy JVM work. Drop to 3-4 if the job is Python-UDF-heavy (each task spawns a Python worker that competes for overhead memory).
- **Keep heap ≤ ~40 GB** so the JVM stays under the compressed-oops 32 GB pointer boundary where it makes sense, and full GCs stay short. Larger memory needs go off-heap (`spark.memory.offHeap.enabled=true`) or to more executors.
- **Set `spark.executor.memoryOverhead` explicitly** (default `max(384m, 0.1×heap)` is too small for big shuffles and Python). 15-18% of the container is a safe floor.
- **Make partition count a multiple of total slots.** With 297 × 5 = 1,485 slots, set `spark.sql.shuffle.partitions` to ~1,500 or let AQE coalesce from a higher number.

## Benchmark (representative)

Job: nightly 1.2 TB fact-to-dimension join + aggregation, Spark 3.5 on EMR 7.x, S3 source, Iceberg sink. Same total cluster (100 × `r6gd.4xlarge`), only executor shape and AQE changed. Numbers are medians over 7 runs.

| Metric | Before (400 × 1c/4g, no AQE) | After (297 × 5c/33g, AQE) | Notes |
|--------|------------------------------|----------------------------|-------|
| Stage duration (join) | 42 min | 11 min | Straggler tail removed |
| Shuffle read | 890 GB | 120 GB | Broadcast under 64m threshold + AQE coalesce |
| Shuffle write | 760 GB | 105 GB | Fewer, larger partitions |
| p99 task time | 18 min | 45 sec | Skew split by `skewJoin` |
| GC time / task time | 4% (thin) | 6% | Thin had low GC but high overhead |
| Idle core-seconds / stage | ~2,400 | ~210 | Slots aligned to partitions |
| Wall clock (end-to-end) | 58 min | 17 min | |
| Cost / run (on-demand) | ~$41 | ~$12 | Same nodes, shorter runtime |

Assumptions: identical input, warm S3, external shuffle service enabled in the "before" thin config (otherwise it would have been worse). The "before" GC looks fine because thin executors rarely GC — they fail on network and overhead instead.

## Tradeoffs

- **Fewer, fatter executors raise blast radius.** Losing one 5-core executor kills 5 tasks and may trigger shuffle re-fetch. With dynamic allocation and `shuffleTracking`, recovery is bounded but not free.
- **Larger heaps risk longer full-GC pauses.** The 40 GB ceiling is a guardrail; exceed it and you trade idle cores for stop-the-world stalls. Off-heap is the escape hatch but adds tuning surface.
- **Explicit overhead reduces usable heap.** Reserving 6 GB overhead on a 39 GB container means 33 GB heap — if a job is heap-bound and not shuffle-bound, that's wasted RAM.
- **Dynamic allocation adds scheduling latency.** Cold-start of new executors costs 10-30s; for sub-minute jobs, static allocation is faster.

**Revert path:** executor shape is pure submit-time config. Keep the previous `spark.executor.{cores,memory,instances}` and `spark.executor.memoryOverhead` in the job's config file under a commented block; reverting is a one-line redeploy with no code change and no state migration.

## Production guidance

- **Roll out per-pipeline, not fleet-wide.** Executor shape is workload-specific — a shape tuned for a shuffle-heavy join will starve a Python-UDF scoring job. Canary on one pipeline, compare event logs, then promote.
- **Pin the regression monitor to stage duration and idle core-seconds**, not just wall clock. Wall clock hides a faster stage masked by a slower S3 commit. Alert if `stage_duration_p50` regresses > 20% vs the trailing 7-run baseline.
- **Keep the Spark History Server retention long enough** (`spark.history.fs.cleaner.maxAge=30d`) to diff before/after event logs after a change lands.
- **Fleet view:** publish a node-shape table (cores/exec, heap, overhead) per instance type as a shared default, but let each pipeline override. Tag jobs that override so capacity planning knows the real per-job footprint.
- For the related runtime levers — coalescing partitions and splitting skew — see [aqe](../aqe/README.md) and [skew-handling](../skew-handling/README.md). For sizing the memory inside each executor, see [memory-tuning](../memory-tuning/README.md).

## Code example

```python
from pyspark.sql import SparkSession

# Balanced shape for r6gd.4xlarge nodes (16 vCPU / 128 GB), shuffle-heavy join.
spark = (
    SparkSession.builder
    .appName("fact_dim_nightly_join")
    .config("spark.executor.cores", "5")
    .config("spark.executor.memory", "33g")
    .config("spark.executor.memoryOverhead", "6g")     # netty + shuffle + python
    .config("spark.executor.instances", "297")
    .config("spark.driver.memory", "16g")
    .config("spark.driver.cores", "4")
    # AQE so executor shape doesn't have to absorb skew / wrong partition counts
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    .config("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
    .config("spark.sql.shuffle.partitions", "1500")     # ~ total slots, AQE coalesces down
    .getOrCreate()
)

fact = spark.read.format("iceberg").load("warehouse.txn_events")          # ~1.2 TB
dim = spark.read.format("iceberg").load("warehouse.merchant_dim")         # ~1.5 GB

# dim is under the 64m broadcast threshold after column pruning -> broadcast hash join,
# no shuffle of the 1.2 TB side for the lookup.
result = (
    fact.join(dim, "merchant_id", "left")
        .groupBy("merchant_id", "txn_date")
        .agg({"amount": "sum", "txn_id": "count"})
)

(result.writeTo("warehouse.merchant_daily_agg")
       .partitionedBy("txn_date")
       .overwritePartitions())
```

Confirm the shape took effect after launch — check the Executors tab for `Cores: 5`, `On Heap Memory ~ 33 GB`, and `GC Time < 10%` of task time. If GC is high, the heap is too big for the workload; drop to 4 cores / 26 GB and add executors.
