"""
Lab 03 — Python S3 Sink: consume from Kafka and write to MinIO as Parquet.

This replicates what Kafka Connect's S3 sink connector does, in pure Python:
  - Consume messages from transactions.raw
  - Accumulate into a batch
  - Flush each batch as a Snappy-compressed Parquet file to MinIO
  - Commit offsets ONLY after the file is confirmed written  (at-least-once)

Why at-least-once and not exactly-once here?
  Offsets are committed after the S3 write succeeds. If the process crashes
  after writing but before committing, the same batch gets reprocessed and
  written again (duplicate file). True exactly-once to S3 requires either
  idempotent file naming (which we do via batch number) or Kafka transactions
  (Lab 02). For most S3 sinks, at-least-once + idempotent write is sufficient.

S3 path structure (Hive-partitioned, readable by Spark/Athena):
  s3://kafka-sink/raw/date=2026-06-28/hour=16/batch-000001.parquet
"""
import io
import json
import time
from datetime import datetime, timezone

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from confluent_kafka import Consumer, KafkaException

BOOTSTRAP      = "localhost:19092"
TOPIC          = "transactions.raw"
GROUP_ID       = "lab03-s3-sink"

BATCH_SIZE     = 100   # flush after this many messages
FLUSH_INTERVAL = 30    # or after this many seconds (whichever comes first)

ENDPOINT = "http://localhost:19000"
BUCKET   = "kafka-sink"
ACCESS   = "minioadmin"
SECRET   = "minioadmin"
PREFIX   = "raw"


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS,
        aws_secret_access_key=SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def flush(s3, records: list, batch_num: int, reason: str) -> str:
    df  = pd.DataFrame(records)
    now = datetime.now(timezone.utc)
    key = (
        f"{PREFIX}/"
        f"date={now.strftime('%Y-%m-%d')}/"
        f"hour={now.strftime('%H')}/"
        f"batch-{batch_num:06d}.parquet"
    )
    buf = io.BytesIO()
    pq.write_table(
        pa.Table.from_pandas(df, preserve_index=False),
        buf,
        compression="snappy",
    )
    buf.seek(0)
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    size_kb = buf.tell() / 1024
    print(
        f"  [{reason:<10}] batch={batch_num:06d}"
        f"  rows={len(records):>4,}"
        f"  size={size_kb:>5.1f}KB"
        f"  → s3://{BUCKET}/{key}"
    )
    return key


def run() -> None:
    s3 = s3_client()

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    batch      = []
    batch_num  = 0
    last_flush = time.time()
    total_rows = 0

    print(f"[START] {TOPIC} → MinIO s3://{BUCKET}/{PREFIX}/")
    print(f"        flush every {BATCH_SIZE} msgs or {FLUSH_INTERVAL}s")
    print(f"        MinIO console → http://localhost:19001\n")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                if batch and (time.time() - last_flush) >= FLUSH_INTERVAL:
                    flush(s3, batch, batch_num, "TIME")
                    consumer.commit(asynchronous=False)
                    total_rows += len(batch)
                    batch, batch_num, last_flush = [], batch_num + 1, time.time()
                continue

            if msg.error():
                raise KafkaException(msg.error())

            batch.append(json.loads(msg.value().decode("utf-8")))

            if len(batch) >= BATCH_SIZE:
                flush(s3, batch, batch_num, "BATCH")
                consumer.commit(asynchronous=False)
                total_rows += len(batch)
                batch, batch_num, last_flush = [], batch_num + 1, time.time()

    except KeyboardInterrupt:
        if batch:
            flush(s3, batch, batch_num, "EXIT")
            consumer.commit(asynchronous=False)
            total_rows += len(batch)
        print(f"\n[DONE] {total_rows:,} rows → {batch_num + 1} Parquet files")
        print(f"       Run: make lab-03-verify")
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
