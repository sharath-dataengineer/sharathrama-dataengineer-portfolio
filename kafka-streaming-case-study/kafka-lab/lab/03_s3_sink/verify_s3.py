"""
Lab 03 — Verify: confirm data landed in MinIO (local S3).

Run after:  make lab-01-produce  (wait ~60s for connector to flush)
"""
import json

import boto3
from botocore.config import Config

ENDPOINT   = "http://localhost:19000"
BUCKET     = "kafka-sink"
PREFIX     = "raw/transactions.raw/"

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)


def verify() -> None:
    resp    = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX)
    objects = resp.get("Contents", [])

    if not objects:
        print(f"[EMPTY] No files yet under s3://{BUCKET}/{PREFIX}")
        print("        Produce more events and wait ~60s for the connector to flush:")
        print("          make lab-01-produce")
        return

    total_bytes = sum(o["Size"] for o in objects)
    print(f"[OK] {len(objects)} file(s) — {total_bytes:,} bytes total\n")

    for obj in objects:
        print(f"  {obj['Key']}  ({obj['Size']:,} bytes)")

    # Preview up to 3 records from the most-recently-written file
    latest = sorted(objects, key=lambda o: o["LastModified"])[-1]
    print(f"\n[PREVIEW] {latest['Key']}")
    body = s3.get_object(Bucket=BUCKET, Key=latest["Key"])["Body"].read().decode()
    for i, line in enumerate(body.strip().splitlines()[:3], 1):
        record = json.loads(line)
        print(
            f"  {i}. tx={record.get('transaction_id', '')[:8]}..."
            f"  company={record.get('company_id')}"
            f"  amount=${record.get('amount')}"
            f"  ts={record.get('event_ts', '')[:19]}"
        )


if __name__ == "__main__":
    verify()
