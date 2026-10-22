"""
Lab 03 — Enterprise S3 Sink: consume from Kafka and write to your data lake.

Same logic as python_s3_sink.py but targets real S3 instead of local MinIO.
Uses the emr_ops AWS profile (refreshed via eiamCli).

S3 path:
  s3://idl-t4ieda-ent-care-uw2-processing-t4idna-prf/care_stg_prf/kafka-lab/
  └── date=2026-06-29/hour=00/batch-000001.parquet
"""
import io
import json
import time
from datetime import datetime, timezone

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from confluent_kafka import Consumer, KafkaException

BOOTSTRAP      = "localhost:19092"
TOPIC          = "transactions.raw"
GROUP_ID       = "lab03-enterprise-s3-sink"

BATCH_SIZE     = 100
FLUSH_INTERVAL = 30

AWS_PROFILE = "emr_ops"
AWS_REGION  = "us-west-2"
BUCKET      = "idl-t4ieda-ent-care-uw2-processing-t4idna-prf"
PREFIX      = "care_stg_prf/kafka-lab"


def s3_client():
    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
    return session.client("s3")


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

    print(f"[START] {TOPIC} → s3://{BUCKET}/{PREFIX}/")
    print(f"        profile={AWS_PROFILE}  region={AWS_REGION}")
    print(f"        flush every {BATCH_SIZE} msgs or {FLUSH_INTERVAL}s\n")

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
        print(f"\n[DONE] {total_rows:,} rows written to s3://{BUCKET}/{PREFIX}/")
        print(f"       aws s3 ls s3://{BUCKET}/{PREFIX}/ --profile {AWS_PROFILE} --region {AWS_REGION}")
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
