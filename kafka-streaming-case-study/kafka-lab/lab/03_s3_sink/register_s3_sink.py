"""
Lab 03 — Kafka Connect S3 Sink to MinIO (local S3).

What Kafka Connect gives you
  A connector is a managed, fault-tolerant, offset-tracked process that reads
  from Kafka and writes to an external system. You configure it via REST — no
  producer/consumer code needed. Connect handles retries, offset commits, and
  worker restarts automatically.

Key config decisions:

  flush.size / rotate.interval.ms
    A file is flushed to S3 when EITHER condition is met — whichever comes
    first. flush.size=100 means "write a file every 100 records". rotate.interval.ms
    means "write a file every N ms even if flush.size isn't reached".
    In production: tune flush.size for throughput, rotate.interval for latency.

  partitioner.class = TimeBasedPartitioner
    Organises output as  raw/transactions.raw/year=YYYY/month=MM/day=dd/hour=HH/
    This Hive-compatible layout lets Athena/Glue/Spark auto-discover partitions
    without a manual MSCK REPAIR TABLE.

  timestamp.extractor = RecordField + timestamp.field = event_ts
    Uses the event's own timestamp for partitioning — not the time the connector
    wrote the file. Critical difference: a late-arriving event from yesterday
    lands in yesterday's S3 partition, not today's.

  format.class = JsonFormat
    JSON is readable but large. In production: ParquetFormat with schema registry
    gives 3-5x compression and predicate pushdown.

  exactly-once in Connect
    Connect tracks offsets in its own _connect-offsets topic. Combined with S3's
    atomic PUT, this gives at-least-once delivery. True exactly-once requires
    either idempotent sink writes or an external dedup step.
"""
import json
import time

import requests

CONNECT_URL    = "http://localhost:8083"
CONNECTOR_NAME = "s3-sink-transactions"

CONFIG = {
    "connector.class":           "io.confluent.connect.s3.S3SinkConnector",
    "tasks.max":                 "1",
    "topics":                    "transactions.raw",

    # MinIO (local S3) — note: kafka-connect runs inside Docker, so use minio:9000
    "s3.region":                 "us-east-1",
    "s3.bucket.name":            "kafka-sink",
    "s3.part.size":              "5242880",
    "store.url":                 "http://minio:9000",
    "aws.access.key.id":         "minioadmin",
    "aws.secret.access.key":     "minioadmin",

    "storage.class":             "io.confluent.connect.s3.storage.S3Storage",
    "format.class":              "io.confluent.connect.s3.format.json.JsonFormat",

    # Flush: every 100 records OR every 60s, whichever comes first
    "flush.size":                "100",
    "rotate.interval.ms":        "60000",
    "rotate.schedule.interval.ms": "3600000",  # hard flush every hour

    # Hive-compatible partition layout using event timestamp
    "topics.dir":                "raw",
    "partitioner.class":         "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    "path.format":               "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
    "locale":                    "en_US",
    "timezone":                  "UTC",
    "timestamp.extractor":       "RecordField",
    "timestamp.field":           "event_ts",

    "schema.compatibility":      "NONE",
    "key.converter":             "org.apache.kafka.connect.storage.StringConverter",
    "value.converter":           "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
}


def wait_for_connect(retries: int = 30) -> None:
    for i in range(retries):
        try:
            r = requests.get(f"{CONNECT_URL}/connectors", timeout=3)
            if r.status_code == 200:
                print("[OK] Kafka Connect is ready")
                return
        except Exception:
            pass
        print(f"[WAIT] Connect not ready ({i + 1}/{retries})...")
        time.sleep(5)
    raise RuntimeError("Kafka Connect did not become ready")


def register() -> None:
    wait_for_connect()

    payload = {"name": CONNECTOR_NAME, "config": CONFIG}
    r = requests.post(
        f"{CONNECT_URL}/connectors",
        headers={"Content-Type": "application/json"},
        data=json.dumps(payload),
    )

    if r.status_code in (200, 201):
        print(f"[REGISTERED] {CONNECTOR_NAME}")
    elif r.status_code == 409:
        print(f"[EXISTS] updating {CONNECTOR_NAME}...")
        r2 = requests.put(
            f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/config",
            headers={"Content-Type": "application/json"},
            data=json.dumps(CONFIG),
        )
        print(f"[UPDATED] status={r2.status_code}")
    else:
        print(f"[ERROR] status={r.status_code}  body={r.text}")
        return

    time.sleep(2)
    status()


def status() -> None:
    r = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
    print(json.dumps(r.json(), indent=2))
    print("\nConnector running. Now produce some events:")
    print("  make lab-01-produce")
    print("\nWait ~60s then check MinIO:")
    print("  make lab-03-verify")
    print("  or open http://localhost:9001  (minioadmin / minioadmin)")


if __name__ == "__main__":
    register()
