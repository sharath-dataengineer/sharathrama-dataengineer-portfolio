"""
Skew mitigation via key salting.

Problem: a power-law key distribution causes one or a few reducers to handle
the bulk of the data — straggler tasks that hold up the entire stage.

Two patterns:
  1. Salt + partial aggregate — works for GROUP BY aggregations
  2. Skew join hint (AQE) — works for joins; let Spark split the hot key

Anonymized — table names are illustrative placeholders.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("skew-example").getOrCreate()


# ── Pattern 1: Salt + partial aggregate ─────────────────────────────────────
# Use case: SUM/COUNT by a high-cardinality key with hot values
# (e.g. a handful of company IDs accounting for 40% of rows)

transactions = spark.table("analytics_mart.fact_transactions")

SALT_BUCKETS = 20   # tune: more buckets = less skew, more shuffle overhead

salted = transactions.withColumn(
    "salt", (F.rand() * SALT_BUCKETS).cast("int")
)

# Phase 1: partial aggregate on salted key
partial = (
    salted
    .groupBy("company_id", "product_code", "salt")
    .agg(F.sum("amount").alias("partial_amount"), F.count("*").alias("partial_cnt"))
)

# Phase 2: merge partial results — small shuffle, no hot keys
result = (
    partial
    .groupBy("company_id", "product_code")
    .agg(
        F.sum("partial_amount").alias("total_amount"),
        F.sum("partial_cnt").alias("row_count"),
    )
)

result.write.mode("overwrite").saveAsTable("analytics_mart.company_product_summary")


# ── Pattern 2: AQE skew join hint ───────────────────────────────────────────
# Use case: joining two large tables where one side has hot keys
# Requires spark.sql.adaptive.enabled = true (AQE)

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
# Split partitions larger than 256 MB — tune to your executor memory
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "268435456")

orders = spark.table("analytics_mart.fact_orders")
advisors = spark.table("analytics_mart.dim_advisor")

# AQE detects and splits skewed partitions at runtime — no code change needed
joined = orders.join(advisors, "advisor_id", "left")

# Verify in Spark UI: SkewedJoin node in the plan, no straggler tasks
joined.explain(mode="formatted")
