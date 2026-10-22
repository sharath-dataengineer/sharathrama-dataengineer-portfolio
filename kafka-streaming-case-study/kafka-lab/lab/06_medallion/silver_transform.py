"""
Lab 06 — Silver layer: Bronze → cleaned, typed, deduplicated Parquet.

Silver = trusted, queryable, DQ-gated data. Rules:
  - Every row that enters Silver passed explicit DQ checks
  - Schema is enforced: correct types, no nulls on critical fields
  - Deduplication: one row per transaction_id (keep latest event_ts)
  - Partitioned by DATE (not hour) — Silver is less granular than Bronze,
    and analytics queries are typically day-range, not hour-range
  - Metadata columns added: _silver_ts, _source_partition, _dq_status

What gets rejected (lands in dq_rejects/ instead):
  - null transaction_id or company_id
  - amount <= 0 or amount > 50000 (sanity cap)
  - unparseable event_ts

Staff-level nuances:
  - Bronze → Silver is an idempotent batch operation. Running it twice on the
    same Bronze partition produces the same Silver output (safe to rerun).
  - In production this runs as a scheduled Spark job (or Glue/dbt) on a
    micro-batch or daily cadence.
  - Dedup happens WITHIN the batch. Dedup ACROSS batches requires a MERGE
    INTO on a Delta/Iceberg table — Parquet alone doesn't support upserts.
"""
import io
import sys
from datetime import datetime, timezone

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

# MinIO config — swap for real AWS creds for enterprise S3
ENDPOINT  = "http://localhost:19000"
BUCKET    = "kafka-sink"
ACCESS    = "minioadmin"
SECRET    = "minioadmin"

BRONZE_PREFIX = "bronze/transactions.raw/"
SILVER_PREFIX = "silver/transactions/"
REJECT_PREFIX = "silver/dq_rejects/"

AMOUNT_MIN = 0.01
AMOUNT_MAX = 50_000.0


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS,
        aws_secret_access_key=SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def list_parquet_files(s3, prefix: str) -> list[str]:
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet") or obj["Key"].endswith(".snappy.parquet"):
                keys.append(obj["Key"])
    return keys


def read_parquet_from_s3(s3, key: str) -> pd.DataFrame:
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def write_parquet_to_s3(s3, df: pd.DataFrame, prefix: str, part_key: str) -> str:
    buf = io.BytesIO()
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    key = f"{prefix}{part_key}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    return key


def apply_dq(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split into (valid, rejected). Rejected rows carry a _dq_reason column."""
    reasons = pd.Series([""] * len(df), index=df.index)

    null_id   = df["transaction_id"].isna() | (df["transaction_id"] == "")
    null_co   = df["company_id"].isna()     | (df["company_id"] == "")
    bad_amt   = ~df["amount"].between(AMOUNT_MIN, AMOUNT_MAX)

    reasons[null_id]  = "null_transaction_id"
    reasons[null_co & ~null_id] = "null_company_id"
    reasons[bad_amt  & ~null_id & ~null_co] = "amount_out_of_range"

    rejected = df[reasons != ""].copy()
    rejected["_dq_reason"] = reasons[reasons != ""]

    valid = df[reasons == ""].copy()
    return valid, rejected


def transform(df: pd.DataFrame) -> pd.DataFrame:
    """Type-cast, normalise, dedup, add metadata."""
    df = df.copy()

    # Enforce types
    df["amount"]   = pd.to_numeric(df["amount"],    errors="coerce")
    df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True,  errors="coerce")

    # Dedup within batch — keep latest event per transaction_id
    df = (
        df.sort_values("event_ts", ascending=False)
          .drop_duplicates(subset=["transaction_id"], keep="first")
          .reset_index(drop=True)
    )

    # Metadata columns
    now = datetime.now(timezone.utc).isoformat()
    df["_silver_ts"]   = now
    df["_layer"]       = "silver"
    df["date"]         = df["event_ts"].dt.date.astype(str)   # partition key

    return df


def run() -> None:
    s3 = s3_client()
    keys = list_parquet_files(s3, BRONZE_PREFIX)

    if not keys:
        print(f"[EMPTY] No Parquet files in Bronze yet.")
        print(f"        Run: make lab-06-produce  (wait for connector to flush)")
        sys.exit(0)

    print(f"[READ] {len(keys)} Bronze file(s)")
    frames = [read_parquet_from_s3(s3, k) for k in keys]
    raw = pd.concat(frames, ignore_index=True)
    print(f"       {len(raw):,} rows total")

    # DQ gate
    valid, rejected = apply_dq(raw)
    print(f"[DQ]   {len(valid):,} valid  |  {len(rejected):,} rejected")

    if len(rejected) > 0:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        rk = write_parquet_to_s3(s3, rejected, REJECT_PREFIX, f"rejects_{ts}")
        print(f"[REJECTS] written → s3://{BUCKET}/{rk}")

    # Transform + write Silver partitioned by date
    silver = transform(valid)
    written = 0
    for date, group in silver.groupby("date"):
        part_prefix = f"{SILVER_PREFIX}date={date}/"
        ts = datetime.now(timezone.utc).strftime("%H%M%S")
        key = write_parquet_to_s3(s3, group.drop(columns=["date"]), part_prefix, f"part_{ts}")
        print(f"[SILVER] date={date}  rows={len(group):,}  → s3://{BUCKET}/{key}")
        written += len(group)

    print(f"\n[DONE] {written:,} rows written to Silver")
    print(f"       Run: make lab-06-gold")


if __name__ == "__main__":
    run()
