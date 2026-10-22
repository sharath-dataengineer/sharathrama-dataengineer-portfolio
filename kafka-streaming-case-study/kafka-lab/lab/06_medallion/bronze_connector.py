"""
Lab 06 — Bronze layer: Kafka → S3 as Parquet (Snappy-compressed).

Bronze = raw, schema-faithful, immutable landing zone.
  - Never transform data in Bronze — write exactly what arrived in Kafka
  - Partitioned by event timestamp (year/month/day/hour) for efficient
    time-range queries and incremental Silver processing
  - Snappy compression: ~3x smaller than JSON, fast encode/decode
  - Parquet: columnar — analytical queries scan only the columns they need

Why Parquet over JSON for Bronze?
  A 1M-row JSON file is ~500MB. The same data as Snappy-Parquet is ~80MB.
  More importantly: SELECT amount FROM bronze WHERE company_id = 'co_1234'
  on Parquet reads only the amount and company_id columns — not the whole row.
  On raw JSON the query engine reads every byte of every row.

Why AvroConverter for the S3 sink?
  The connector reads Kafka messages that were Avro-serialized by the producer.
  The AvroConverter fetches the schema from Schema Registry (by schema ID in
  the message header) and hands a typed schema to ParquetFormat, which uses
  it to write strongly-typed Parquet columns. Without a schema, Parquet would
  fall back to string-typed columns — defeating the point.

S3 layout:
  bronze/transactions.raw/year=2026/month=06/day=28/hour=10/<uuid>.parquet
"""
import json
import time

import requests

CONNECT_URL    = "http://localhost:8083"
CONNECTOR_NAME = "bronze-s3-parquet"

# MinIO (local S3) — use real bucket/region for the enterprise S3 variant
BUCKET = "kafka-sink"
REGION = "us-east-1"
STORE_URL = "http://minio:9000"   # remove this line for real S3

CONFIG = {
    "connector.class":     "io.confluent.connect.s3.S3SinkConnector",
    "tasks.max":           "1",
    "topics":              "transactions.raw",

    "s3.region":           REGION,
    "s3.bucket.name":      BUCKET,
    "s3.part.size":        "5242880",
    "store.url":           STORE_URL,    # MinIO only — remove for real S3
    "aws.access.key.id":   "minioadmin", # MinIO only — remove for real S3
    "aws.secret.access.key": "minioadmin",

    "storage.class":       "io.confluent.connect.s3.storage.S3Storage",

    # Parquet + Snappy — industry standard for data lake landing
    "format.class":        "io.confluent.connect.s3.format.parquet.ParquetFormat",
    "parquet.codec":       "snappy",

    # Flush: 1000 records OR 5 minutes — tune for your throughput
    "flush.size":          "1000",
    "rotate.interval.ms":  "300000",
    "rotate.schedule.interval.ms": "3600000",

    # Hive-compatible time partitioning using event_ts from the message
    "topics.dir":          "bronze",
    "partitioner.class":   "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    "path.format":         "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
    "locale":              "en_US",
    "timezone":            "UTC",
    "timestamp.extractor": "RecordField",
    "timestamp.field":     "event_ts",

    # AvroConverter reads schema from Schema Registry using the ID embedded
    # in the message header — produces typed Parquet columns, not strings
    "key.converter":       "org.apache.kafka.connect.storage.StringConverter",
    "value.converter":     "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "http://schema-registry:8081",
}


def wait_for_connect(retries: int = 20) -> None:
    for i in range(retries):
        try:
            r = requests.get(f"{CONNECT_URL}/connectors", timeout=3)
            if r.status_code == 200:
                print("[OK] Kafka Connect ready")
                return
        except Exception:
            pass
        print(f"[WAIT] Connect not ready ({i + 1}/{retries})...")
        time.sleep(5)
    raise RuntimeError("Kafka Connect not ready")


def register() -> None:
    wait_for_connect()

    existing = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}")
    if existing.status_code == 200:
        print(f"[EXISTS] Updating {CONNECTOR_NAME}...")
        r = requests.put(
            f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/config",
            headers={"Content-Type": "application/json"},
            data=json.dumps(CONFIG),
        )
        print(f"[UPDATED] status={r.status_code}")
    else:
        r = requests.post(
            f"{CONNECT_URL}/connectors",
            headers={"Content-Type": "application/json"},
            data=json.dumps({"name": CONNECTOR_NAME, "config": CONFIG}),
        )
        if r.status_code in (200, 201):
            print(f"[REGISTERED] {CONNECTOR_NAME}")
        else:
            print(f"[ERROR] {r.status_code}: {r.text}")
            return

    time.sleep(2)
    s = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
    print(json.dumps(s.json(), indent=2))
    print(f"\nBronze connector running.")
    print(f"  Now produce Avro events:     make lab-06-produce")
    print(f"  Then run Silver transform:   make lab-06-silver")


if __name__ == "__main__":
    register()
