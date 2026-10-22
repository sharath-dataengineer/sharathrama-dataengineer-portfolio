"""
Lab 02 — Exactly-once: Consume-Transform-Produce (EOS loop).

The problem
  At-least-once consumer + at-least-once producer = at-least-twice end-to-end.
  If your process crashes between writing the output and committing the input
  offset, the same input message is reprocessed and the output is duplicated.

The solution: send_offsets_to_transaction()
  1. Consumer reads from transactions.raw  (isolation.level=read_committed)
  2. Transform: classify risk tier
  3. Producer writes result to transactions.enriched
  4. Producer commits the consumer's offset as PART OF the same transaction

  Step 4 is the key. The offset commit and the output record are atomic.
  If the process crashes at any point:
    - Transaction rolled back → output record never visible to downstream
    - Consumer offset NOT advanced → same input message reprocessed next restart
    - Result: exactly the same output, exactly once

  isolation.level=read_committed on the consumer means it only reads messages
  from committed transactions — it never sees partial writes from upstream.

Why this matters at Staff level
  This pattern is the foundation of Kafka Streams and Flink's exactly-once mode.
  Understanding it lets you evaluate whether a pipeline truly has EOS or just
  claims to — and it lets you reason about what happens during a failover.
"""
import json
import signal
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

BOOTSTRAP      = "localhost:19092"
SOURCE_TOPIC   = "transactions.raw"
SINK_TOPIC     = "transactions.enriched"
GROUP_ID       = "lab02-eos-group"

running = True


def handle_sigint(sig, frame):
    global running
    print("\n[SHUTDOWN] stopping EOS loop...")
    running = False


def transform(event: dict) -> dict:
    amount = event.get("amount", 0)
    return {
        **event,
        "risk_tier":  "HIGH" if amount > 300 else "LOW",
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }


def run() -> None:
    signal.signal(signal.SIGINT, handle_sigint)

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
        # Only read messages from committed transactions
        "isolation.level":    "read_committed",
    })

    producer = Producer({
        "bootstrap.servers":                    BOOTSTRAP,
        "enable.idempotence":                   True,
        "transactional.id":                     "lab02-eos-transform-1",
        "acks":                                 "all",
        "max.in.flight.requests.per.connection": 5,
    })
    producer.init_transactions()

    consumer.subscribe([SOURCE_TOPIC])
    print(f"EOS loop running: {SOURCE_TOPIC} → {SINK_TOPIC}\n")

    processed = 0

    try:
        while running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[ERROR] {msg.error()}", file=sys.stderr)
                continue

            event  = json.loads(msg.value())
            result = transform(event)

            producer.begin_transaction()
            try:
                producer.produce(
                    SINK_TOPIC,
                    key=msg.key(),
                    value=json.dumps(result).encode(),
                )

                # Commit consumer offset INSIDE the transaction — this is EOS
                offsets = [TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)]
                producer.send_offsets_to_transaction(
                    offsets,
                    consumer.consumer_group_metadata(),
                )
                producer.commit_transaction()

                processed += 1
                print(
                    f"[EOS]  offset={msg.offset()}  tx={event['transaction_id'][:8]}..."
                    f"  tier={result['risk_tier']}"
                )

            except Exception as e:
                producer.abort_transaction()
                print(f"[ABORT] {e}", file=sys.stderr)

    finally:
        consumer.close()
        print(f"\n[DONE] Processed {processed} messages with exactly-once semantics")


if __name__ == "__main__":
    run()
