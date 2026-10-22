"""
Lab 06 — Gold layer: Silver → business-ready aggregated metrics.

Gold = curated, aggregated, analytics-ready. Rules:
  - Only derived/aggregated data — no raw rows
  - Designed for a specific consumer: dashboards, reports, ML features
  - Denormalized for read performance (no JOINs needed at query time)
  - Typically daily or hourly grain, not event-level

Three Gold tables this script produces:

  1. hourly_revenue
       grain: product_code × hour
       metrics: total_amount, tx_count, avg_amount, refund_count
       consumer: revenue dashboard, ops monitoring

  2. company_daily_summary
       grain: company_id × date
       metrics: total_spend, tx_count, top_product
       consumer: customer 360, account health

  3. product_funnel
       grain: product_code × date
       metrics: purchase_count, refund_count, refund_rate
       consumer: product analytics, finance reporting

Staff-level nuances:
  - Gold tables should be SMALL and query-fast. If a Gold table is growing
    to hundreds of millions of rows, it is probably a Silver table in disguise.
  - In production: Gold is typically written to an OLAP store (Redshift,
    BigQuery, Snowflake) not just S3, so BI tools can query it directly.
  - Rerunning Gold for a date partition is idempotent only if you overwrite
    the partition — never append to Gold.
"""
import io
import sys
from datetime import datetime, timezone

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

ENDPOINT = "http://localhost:19000"
BUCKET   = "kafka-sink"
ACCESS   = "minioadmin"
SECRET   = "minioadmin"

SILVER_PREFIX = "silver/transactions/"
GOLD_PREFIX   = "gold/"


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS,
        aws_secret_access_key=SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def read_silver(s3) -> pd.DataFrame:
    paginator = s3.get_paginator("list_objects_v2")
    frames = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=SILVER_PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
                frames.append(pd.read_parquet(io.BytesIO(body)))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def write_gold(s3, df: pd.DataFrame, table_name: str, part_key: str = "all") -> None:
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), buf, compression="snappy")
    buf.seek(0)
    key = f"{GOLD_PREFIX}{table_name}/{part_key}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    print(f"[GOLD]  {table_name}  rows={len(df):,}  → s3://{BUCKET}/{key}")


def build_hourly_revenue(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["hour"]      = pd.to_datetime(df["event_ts"]).dt.floor("h").dt.strftime("%Y-%m-%dT%H:00")
    df["is_refund"] = df["tx_type"] == "REFUND"
    return (
        df.groupby(["product_code", "hour"])
          .agg(
              total_amount  = ("amount",    "sum"),
              tx_count      = ("amount",    "count"),
              avg_amount    = ("amount",    "mean"),
              refund_count  = ("is_refund", "sum"),
          )
          .round({"total_amount": 2, "avg_amount": 2})
          .reset_index()
          .assign(_gold_ts=datetime.now(timezone.utc).isoformat())
    )


def build_company_daily(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["date"] = pd.to_datetime(df["event_ts"]).dt.date.astype(str)

    def top_product(s):
        return s.value_counts().idxmax() if len(s) > 0 else None

    return (
        df.groupby(["company_id", "date"])
          .agg(
              total_spend   = ("amount",       "sum"),
              tx_count      = ("transaction_id", "count"),
              top_product   = ("product_code", top_product),
          )
          .round({"total_spend": 2})
          .reset_index()
          .assign(_gold_ts=datetime.now(timezone.utc).isoformat())
    )


def build_product_funnel(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["date"]      = pd.to_datetime(df["event_ts"]).dt.date.astype(str)
    df["is_purchase"] = (df["tx_type"] == "PURCHASE").astype(int)
    df["is_refund"]   = (df["tx_type"] == "REFUND").astype(int)

    agg = (
        df.groupby(["product_code", "date"])
          .agg(
              purchase_count = ("is_purchase", "sum"),
              refund_count   = ("is_refund",   "sum"),
              total_revenue  = ("amount",       "sum"),
          )
          .reset_index()
    )
    agg["refund_rate"] = (agg["refund_count"] / agg["purchase_count"].replace(0, 1)).round(4)
    agg["_gold_ts"]    = datetime.now(timezone.utc).isoformat()
    return agg


def run() -> None:
    s3 = s3_client()
    silver = read_silver(s3)

    if silver.empty:
        print("[EMPTY] No Silver data found — run 'make lab-06-silver' first")
        sys.exit(0)

    print(f"[READ] {len(silver):,} Silver rows\n")

    write_gold(s3, build_hourly_revenue(silver),    "hourly_revenue")
    write_gold(s3, build_company_daily(silver),     "company_daily_summary")
    write_gold(s3, build_product_funnel(silver),    "product_funnel")

    print(f"\n[DONE] Gold layer written. Run: make lab-06-verify")


if __name__ == "__main__":
    run()
