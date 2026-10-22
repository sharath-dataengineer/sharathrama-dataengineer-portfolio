"""
Lab 04 — Register the Debezium PostgreSQL CDC connector.

How CDC with Debezium works
  Debezium does NOT query the table. It reads Postgres's Write-Ahead Log (WAL)
  — the same binary log the replica streaming uses. Every INSERT, UPDATE, DELETE
  is captured as a structured event and published to a Kafka topic.

  Topic naming (with prefix "cdc"):
    cdc.public.customers  — all changes to the customers table
    cdc.public.orders     — all changes to the orders table

  Debezium event envelope (before ExtractNewRecordState transform):
    {
      "before": { ...row before change, null for INSERT },
      "after":  { ...row after change,  null for DELETE },
      "source": { lsn, ts_ms, txId, table, ... },
      "op":     "c" | "u" | "d" | "r"   (create/update/delete/read=snapshot)
    }

  With ExtractNewRecordState (SMT configured below):
    The envelope is unwrapped to just the "after" row, plus __op and __source_ts_ms
    as extra fields. Simpler to consume and easier to land in a data lake.

Key config decisions:

  plugin.name = pgoutput
    Native Postgres logical replication protocol (built in since PG 10).
    No server-side plugin to install. Alternative: pgoutput, wal2json, decoderbufs.

  snapshot.mode = initial
    On first run: full table scan to emit current state, then switch to streaming.
    Use 'never' to skip the snapshot and only capture live changes.

  heartbeat.interval.ms = 10000
    Debezium sends a heartbeat to the broker periodically. This advances the
    WAL position even when there are no table changes, preventing the replication
    slot from holding WAL files indefinitely (which can fill the Postgres disk).

  slot.name
    The replication slot persists in Postgres. Kafka knows where it left off
    because the slot tracks the WAL LSN (Log Sequence Number). If you restart
    the connector, it resumes from the last confirmed LSN — no data loss.
"""
import json
import time

import requests

CONNECT_URL    = "http://localhost:8083"
CONNECTOR_NAME = "postgres-cdc"

CONFIG = {
    "connector.class":             "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max":                   "1",

    # Postgres connection (inside Docker network)
    "database.hostname":           "postgres",
    "database.port":               "5432",
    "database.user":               "debezium",
    "database.password":           "debezium",
    "database.dbname":             "lab",

    # Topic prefix: cdc.public.customers, cdc.public.orders
    "topic.prefix":                "cdc",

    # Only capture these tables (comma-separated, schema.table format)
    "table.include.list":          "public.orders,public.customers",

    "plugin.name":                 "pgoutput",
    "slot.name":                   "debezium_lab",
    "publication.name":            "debezium_pub",
    "publication.autocreate.mode": "filtered",

    "snapshot.mode":               "initial",
    "heartbeat.interval.ms":       "10000",
    "decimal.handling.mode":       "double",

    # Unwrap envelope: emit just the "after" row + __op field
    "transforms":                                  "unwrap",
    "transforms.unwrap.type":                      "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.delete.handling.mode":      "rewrite",
    "transforms.unwrap.add.fields":                "op,source.ts_ms,table",

    "key.converter":               "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter":             "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
}


def wait_for_connect(retries: int = 30) -> None:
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
    raise RuntimeError("Kafka Connect did not become ready")


def register() -> None:
    wait_for_connect()

    # Delete if exists (re-registration resets the snapshot)
    existing = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}")
    if existing.status_code == 200:
        print(f"[EXISTS] Deleting {CONNECTOR_NAME} and re-registering...")
        requests.delete(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}")
        time.sleep(3)

    payload = {"name": CONNECTOR_NAME, "config": CONFIG}
    r = requests.post(
        f"{CONNECT_URL}/connectors",
        headers={"Content-Type": "application/json"},
        data=json.dumps(payload),
    )

    if r.status_code in (200, 201):
        print(f"[REGISTERED] {CONNECTOR_NAME}")
    else:
        print(f"[ERROR] {r.status_code}: {r.text}")
        return

    time.sleep(3)
    s = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
    print(json.dumps(s.json(), indent=2))
    print("\nNext steps:")
    print("  1. make lab-04-consume   (start consumer in one terminal)")
    print("  2. make lab-04-seed      (trigger DML changes in another)")


if __name__ == "__main__":
    register()
