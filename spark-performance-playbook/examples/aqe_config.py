"""
Adaptive Query Execution (AQE) — production configuration patterns.

AQE re-plans the query at runtime using actual partition statistics rather
than estimates. Three capabilities matter most in production:
  1. Dynamic partition coalescing — merge small post-shuffle partitions
  2. Skew join handling — split hot partitions transparently
  3. Dynamic broadcast switching — broadcast a relation that turns out to be small

These configs are the baseline we settled on for the 60+ pipeline fleet.
Anonymized — adjust thresholds based on your cluster memory and partition sizes.
"""

from pyspark.sql import SparkSession

# ── Session config ───────────────────────────────────────────────────────────

spark = (
    SparkSession.builder
    .appName("aqe-config-example")
    # Enable AQE — off by default before Spark 3.2, on by default from 3.2+
    .config("spark.sql.adaptive.enabled", "true")

    # ── Partition coalescing ─────────────────────────────────────────────────
    # Target post-shuffle partition size. Spark merges adjacent small partitions
    # until this size is reached. 128 MB is a good starting point; push to 256 MB
    # for write-heavy fact pipelines to reduce output file count.
    .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "134217728")  # 128 MB

    # Min number of post-shuffle partitions — prevents over-coalescing on skewed data
    .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "10")

    # ── Skew join ────────────────────────────────────────────────────────────
    .config("spark.sql.adaptive.skewJoin.enabled", "true")
    # A partition is "skewed" if it is > this threshold AND > skewedPartitionFactor
    # times the median partition size. 256 MB threshold for large fact joins.
    .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "268435456")
    .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")

    # ── Dynamic broadcast ────────────────────────────────────────────────────
    # If a join relation turns out smaller than this at runtime, AQE switches to
    # broadcast even if the optimizer didn't plan it that way. Set conservatively
    # to avoid OOM on executors with high parallelism.
    .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "31457280")  # 30 MB

    # Disable static broadcast threshold — let AQE decide at runtime
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")

    .getOrCreate()
)

# ── Verification: inspect actual plan ───────────────────────────────────────
# After running a join, check the plan for:
#   - AdaptiveSparkPlan — confirms AQE is active
#   - CustomShuffleReader with coalesced/skewed partitions
#   - BroadcastHashJoin where AQE switched from SortMergeJoin

orders    = spark.table("analytics_mart.fact_orders")
bookings  = spark.table("analytics_mart.fact_booking")
advisors  = spark.table("analytics_mart.dim_advisor")  # small dim — AQE may broadcast

result = (
    orders
    .join(bookings, ["company_id", "product_code"], "left")
    .join(advisors, "advisor_id", "left")
)

result.explain(mode="formatted")
# Look for: CustomShuffleReader, AQEShuffleRead, SkewedJoin annotations
