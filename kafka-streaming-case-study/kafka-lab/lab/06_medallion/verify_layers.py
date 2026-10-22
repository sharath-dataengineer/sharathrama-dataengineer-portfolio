"""
Lab 06 — Verify: show row counts, schema, and sample data for all three layers.

Run after:  make lab-06-gold
"""
import io

import boto3
import pandas as pd
from botocore.config import Config

ENDPOINT = "http://localhost:19000"
BUCKET   = "kafka-sink"
ACCESS   = "minioadmin"
SECRET   = "minioadmin"

LAYERS = {
    "BRONZE": "bronze/transactions.raw/",
    "SILVER": "silver/transactions/",
    "GOLD — hourly_revenue":        "gold/hourly_revenue/",
    "GOLD — company_daily_summary": "gold/company_daily_summary/",
    "GOLD — product_funnel":        "gold/product_funnel/",
}


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS,
        aws_secret_access_key=SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def read_all_parquet(s3, prefix: str) -> pd.DataFrame:
    paginator = s3.get_paginator("list_objects_v2")
    frames = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()
                frames.append(pd.read_parquet(io.BytesIO(body)))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def show_layer(name: str, df: pd.DataFrame) -> None:
    sep = "─" * 60
    print(f"\n{sep}")
    print(f"  {name}")
    print(sep)

    if df.empty:
        print("  [EMPTY] No data yet")
        return

    print(f"  rows     : {len(df):,}")
    print(f"  columns  : {list(df.columns)}")

    # dtypes summary
    print(f"  dtypes   :")
    for col, dtype in df.dtypes.items():
        print(f"             {col:<25} {str(dtype)}")

    # Sample rows
    print(f"\n  sample (3 rows):")
    sample = df.sample(min(3, len(df)), random_state=42)
    for _, row in sample.iterrows():
        print(f"    {row.to_dict()}")


def run() -> None:
    s3 = s3_client()
    print("=" * 60)
    print("  Medallion Architecture — Layer Verification")
    print("=" * 60)

    for name, prefix in LAYERS.items():
        df = read_all_parquet(s3, prefix)
        show_layer(name, df)

    # Cross-layer reconciliation check
    print("\n" + "─" * 60)
    bronze = read_all_parquet(s3, "bronze/transactions.raw/")
    silver = read_all_parquet(s3, "silver/transactions/")
    rejects = read_all_parquet(s3, "silver/dq_rejects/")

    if not bronze.empty:
        silver_count  = len(silver)
        reject_count  = len(rejects)
        bronze_count  = len(bronze)
        accounted_for = silver_count + reject_count
        print(f"  RECONCILIATION")
        print(f"    Bronze rows  : {bronze_count:,}")
        print(f"    Silver rows  : {silver_count:,}  (after dedup + DQ)")
        print(f"    DQ rejects   : {reject_count:,}")
        print(f"    Accounted for: {accounted_for:,}  {'✓ matches (post-dedup)' if accounted_for <= bronze_count else '⚠ check dedup logic'}")


if __name__ == "__main__":
    run()
