"""
Kafka → Spark Structured Streaming → analytics sink.

Covers the four hard problems from the case study:
  1. Peak-load handling — maxOffsetsPerTrigger cap + EMR auto-scaling config
  2. Inline DQ — validate each micro-batch, route failures to quarantine topic
  3. Exactly-once semantics — idempotent upsert on transaction_id at the sink
  4. SLA monitoring — end-to-end latency tracked from kafka_ts to write time

Anonymized — infrastructure endpoints and table names are illustrative.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, StringType, StructField, StructType, TimestampType,
)
from pyspark.sql.window import Window

# Single source of truth for the validation rules — shared with the pure-Python
# reference in validation.py (which the unit tests pin down).
from validation import AMOUNT_BOUNDS, VALID_SOURCE_SYSTEMS

KAFKA_BROKERS = "kafka-broker-1:9092,kafka-broker-2:9092"
SOURCE_TOPIC = "transactions"
QUARANTINE_TOPIC = "transactions-dq-quarantine"
CHECKPOINT_BASE = "s3://data-lake/checkpoints/transactions-stream"

# Micro-batch interval: 60s normal, 30s peak (switched via config change)
TRIGGER_INTERVAL = "60 seconds"

# Peak-load cap: prevent a lag spike from overwhelming the sink on catchup
MAX_OFFSETS_PER_TRIGGER = 500_000

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",   StringType(),    nullable=False),
    StructField("company_id",       StringType(),    nullable=False),
    StructField("product_code",     StringType()),
    StructField("amount",           DoubleType()),
    StructField("transaction_type", StringType()),
    StructField("source_system",    StringType()),
    StructField("event_ts",         TimestampType()),
])


def parse_stream(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("d"),
        F.col("timestamp").alias("kafka_ts"),
    ).select("d.*", "kafka_ts")


def validate_and_split(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Inline DQ: classify each row as valid or quarantine.
    Bad rows are routed to the quarantine topic with a failure_reason column
    — they are never silently dropped and never reach the analytics sink.
    """
    is_valid = (
        F.col("transaction_id").isNotNull()
        & F.col("company_id").isNotNull()
        & F.col("amount").between(*AMOUNT_BOUNDS)
        & F.col("source_system").isin(*VALID_SOURCE_SYSTEMS)
        & F.col("event_ts").isNotNull()
    )

    valid = df.filter(is_valid)

    quarantine = df.filter(~is_valid).withColumn(
        "dq_failure_reason",
        F.when(F.col("transaction_id").isNull(), "null_transaction_id")
         .when(F.col("company_id").isNull(), "null_company_id")
         .when(~F.col("amount").between(*AMOUNT_BOUNDS), "amount_out_of_range")
         .when(~F.col("source_system").isin(*VALID_SOURCE_SYSTEMS), "unknown_source_system")
         .when(F.col("event_ts").isNull(), "null_event_ts")
         .otherwise("other"),
    )

    return valid, quarantine


REDSHIFT_URL = "jdbc:redshift://cluster.example.us-east-1.redshift.amazonaws.com:5439/analytics"
REDSHIFT_TARGET = "analytics_mart.fact_transactions"
REDSHIFT_STAGING = "staging.fact_transactions_stg"
REDSHIFT_TMP_DIR = "s3://data-lake/redshift-tmp/transactions"


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """
    Idempotent sink write to Redshift via stage-then-merge.

    Redshift has no Spark `MERGE INTO`, so exactly-once is enforced the way it
    actually works against a warehouse: (1) de-dupe within the micro-batch on
    the business key, (2) bulk-load the batch into a staging table, (3) run a
    DELETE-then-INSERT upsert against the target inside one transaction via the
    connector's postactions. Replaying a micro-batch produces the same result —
    safe for job restarts. End-to-end latency (kafka_ts → now) is stamped for
    SLA monitoring.
    """
    # 1. De-dupe within the batch — keep the newest event per transaction_id
    dedup_window = Window.partitionBy("transaction_id").orderBy(F.col("event_ts").desc())
    batch_df = (
        batch_df
        .withColumn(
            "pipeline_latency_ms",
            (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_ts")) * 1000,
        )
        .withColumn("sink_ts", F.current_timestamp())
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # 2 + 3. Load to staging, then upsert into target in one transaction.
    #        DELETE matching keys, then INSERT the staged rows.
    upsert = f"""
        BEGIN;
        DELETE FROM {REDSHIFT_TARGET}
         USING {REDSHIFT_STAGING}
         WHERE {REDSHIFT_TARGET}.transaction_id = {REDSHIFT_STAGING}.transaction_id;
        INSERT INTO {REDSHIFT_TARGET}
        SELECT * FROM {REDSHIFT_STAGING};
        END;
    """

    (
        batch_df.write
        .format("io.github.spark_redshift_community.spark.redshift")
        .option("url", REDSHIFT_URL)
        .option("dbtable", REDSHIFT_STAGING)
        .option("tempdir", REDSHIFT_TMP_DIR)
        .option("aws_iam_role", "arn:aws:iam::000000000000:role/redshift-copy")
        .option("postactions", upsert)
        .mode("overwrite")   # staging is truncated and reloaded each batch
        .save()
    )


def run(spark: SparkSession) -> None:
    raw = (
        spark.readStream
             .format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BROKERS)
             .option("subscribe", SOURCE_TOPIC)
             .option("startingOffsets", "latest")
             .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
             .option("failOnDataLoss", "false")
             .load()
    )

    parsed = parse_stream(raw)
    valid, quarantine = validate_and_split(parsed)

    # Route quarantine rows to dead-letter topic — never silently drop
    (
        quarantine
        .select(F.to_json(F.struct("*")).alias("value"))
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic", QUARANTINE_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/quarantine")
        .start()
    )

    # Write valid rows — idempotent upsert per micro-batch
    (
        valid
        .writeStream
        .foreachBatch(write_batch)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/main")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("transaction-streaming-pipeline")
        .config("spark.sql.shuffle.partitions", "400")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    run(spark)
