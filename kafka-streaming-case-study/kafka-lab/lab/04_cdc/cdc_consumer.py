"""
Lab 04 — CDC Consumer: process Debezium change events from Kafka.

After ExtractNewRecordState unwrap (configured in register_debezium.py):
  - INSERT / UPDATE: value = current row state + __op, __source_ts_ms, __table
  - DELETE:          value = {"__deleted": "true", ...primary key fields only}
  - Tombstone:       value = None (Kafka compaction marker — skip it)

This consumer maintains an in-memory state dict that mirrors the Postgres tables.
In a real pipeline this would be an upsert into a downstream store (DynamoDB,
Redis, data lake MERGE INTO). The pattern is identical — route on __op, upsert
on INSERT/UPDATE, delete on DELETE.

Snapshot vs live events
  On first run, Debezium emits a snapshot (op=r) for every existing row, then
  switches to live streaming. Your consumer must handle both the same way — an
  'r' event is idempotent against an 'INSERT' for the same row.
"""
import json
import signal
import sys

from confluent_kafka import Consumer, KafkaError

BOOTSTRAP = "localhost:19092"
GROUP_ID  = "lab04-cdc-consumer"
TOPICS    = ["cdc.public.orders", "cdc.public.customers"]

running = True

# In-memory mirror of both tables (simulates a downstream store)
state: dict[str, dict] = {}


def handle_sigint(sig, frame):
    global running
    print("\n[SHUTDOWN] stopping CDC consumer...")
    running = False


def upsert(table: str, pk: int, row: dict) -> None:
    state[f"{table}:{pk}"] = row


def delete(table: str, pk: int) -> None:
    state.pop(f"{table}:{pk}", None)


def process(topic: str, key_raw: bytes | None, value_raw: bytes | None) -> None:
    table = topic.split(".")[-1]

    if value_raw is None:
        # Kafka tombstone — compaction marker, not a business event
        return

    row = json.loads(value_raw)
    key = json.loads(key_raw) if key_raw else {}
    pk  = key.get("id", row.get("id"))
    op  = row.get("__op", "r")

    if row.get("__deleted") == "true" or op == "d":
        delete(table, pk)
        print(f"  [DELETE]   {table} id={pk}")
        return

    label = {"r": "SNAPSHOT", "c": "INSERT", "u": "UPDATE"}.get(op, op)
    upsert(table, pk, row)

    extra = ""
    if table == "orders":
        extra = f"  status={row.get('status')}  amount={row.get('amount')}"
    elif table == "customers":
        extra = f"  tier={row.get('tier')}"

    print(f"  [{label:8s}]  {table} id={pk}  {extra.strip()}")


def run() -> None:
    signal.signal(signal.SIGINT, handle_sigint)

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe(TOPICS)
    print(f"CDC consumer running. Subscribed to: {', '.join(TOPICS)}\n")

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[ERROR] {msg.error()}", file=sys.stderr)
                continue

            process(msg.topic(), msg.key(), msg.value())

    finally:
        consumer.close()
        print(f"\n[STATE] {len(state)} records mirrored from Postgres")
        for k, v in list(state.items())[:10]:
            print(f"  {k}: {v}")


if __name__ == "__main__":
    run()
