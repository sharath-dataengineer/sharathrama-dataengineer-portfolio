"""
Lab 03 (Enterprise) — Kafka Connect S3 Sink to your data lake bucket.

Target: s3://idl-t4ieda-ent-care-uw2-processing-t4idna-prf/kafka-lab/
Region: us-west-2

Prerequisites
  1. Refresh your DDE credentials first:
       Go to DDE portal → refresh → your ~/.aws/credentials is updated
  2. Restart Kafka Connect to pick up new creds:
       docker compose restart kafka-connect
  3. Register this connector:
       make lab-03-sink-enterprise

How credentials flow
  The Connect container has ~/.aws mounted read-only (see docker-compose.yml).
  AWS_PROFILE=care_dm_prd is set in the container environment.
  The S3 connector uses DefaultAWSCredentialsProviderChain, which reads from
  the mounted credentials file using that profile.

  To use emr_ops instead:
    AWS_PROFILE=emr_ops docker compose restart kafka-connect
    python lab/03_s3_sink/register_s3_sink_enterprise.py

Output layout in S3
  kafka-lab/transactions.raw/year=YYYY/month=MM/day=dd/hour=HH/<files>

  Hive-compatible partition layout — Glue crawler will discover it automatically.
  Timestamp comes from the event's own event_ts field (not broker arrival time).

Important: this writes to the prf (performance) environment bucket.
  Use the kafka-lab/ prefix to stay in your own lane.
  Do NOT write to paths owned by other pipelines.
"""
import json
import time

import requests

CONNECT_URL    = "http://localhost:8083"
CONNECTOR_NAME = "s3-sink-enterprise"

BUCKET = "idl-t4ieda-ent-care-uw2-processing-t4idna-prf"
REGION = "us-west-2"
PREFIX = "kafka-lab"

CONFIG = {
    "connector.class":    "io.confluent.connect.s3.S3SinkConnector",
    "tasks.max":          "1",
    "topics":             "transactions.raw",

    # Real AWS S3 — no store.url override (that's MinIO-only)
    "s3.region":          REGION,
    "s3.bucket.name":     BUCKET,
    "s3.part.size":       "5242880",

    # Credentials come from mounted ~/.aws profile (set via AWS_PROFILE in container)
    # Do NOT set aws.access.key.id / aws.secret.access.key here — let the profile handle it

    "storage.class":      "io.confluent.connect.s3.storage.S3Storage",
    "format.class":       "io.confluent.connect.s3.format.json.JsonFormat",

    # Flush: every 100 records OR 60s, whichever comes first
    "flush.size":         "100",
    "rotate.interval.ms": "60000",
    "rotate.schedule.interval.ms": "3600000",

    # Hive-compatible partitioning using event timestamp
    "topics.dir":         PREFIX,
    "partitioner.class":  "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    "path.format":        "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
    "locale":             "en_US",
    "timezone":           "UTC",
    "timestamp.extractor": "RecordField",
    "timestamp.field":    "event_ts",

    "schema.compatibility": "NONE",
    "key.converter":      "org.apache.kafka.connect.storage.StringConverter",
    "value.converter":    "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
}


def wait_for_connect(retries: int = 20) -> None:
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
            print("\nIf you see 'Access Denied':")
            print("  1. Refresh DDE credentials in the browser")
            print("  2. docker compose restart kafka-connect")
            print("  3. Re-run this script")
            return

    time.sleep(2)
    s = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
    print(json.dumps(s.json(), indent=2))
    print(f"\nData will land at:")
    print(f"  s3://{BUCKET}/{PREFIX}/transactions.raw/year=.../month=.../day=.../hour=.../")


if __name__ == "__main__":
    register()
