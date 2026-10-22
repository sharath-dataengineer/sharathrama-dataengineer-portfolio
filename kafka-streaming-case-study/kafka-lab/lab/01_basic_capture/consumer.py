"""
Lab 01 — Consumer: read events from a Kafka topic.

Key concepts:

  Consumer groups
    Multiple consumers sharing the same group.id split the partitions between
    them. Run a second terminal with the same script to see automatic
    rebalancing in action — Kafka redistributes partitions across both.

  enable.auto.commit = False  (manual commit)
    Auto-commit advances the offset on a timer, regardless of whether you
    finished processing the message. If your process crashes after auto-commit
    but before writing to your sink, that message is silently lost.
    Manual commit means: "I processed this message successfully, move the
    offset past it." This gives you at-least-once delivery.

  auto.offset.reset = earliest
    When this consumer group has no committed offset (first run), start from
    the beginning of the topic. Use 'latest' to only see new messages.

  Graceful shutdown
    Catching SIGINT lets you call consumer.close(), which commits the current
    offset cleanly and triggers a cooperative group rebalance — partitions are
    handed off to other consumers without a full rebalance timeout.
"""
import json
import signal
import sys

from confluent_kafka import Consumer, KafkaError

BOOTSTRAP = "localhost:19092"
TOPIC     = "transactions.raw"
GROUP_ID  = "lab01-consumer-group"

running = True


def handle_sigint(sig, frame):
    global running
    print("\n[SHUTDOWN] Ctrl+C received — stopping consumer gracefully...")
    running = False


def run() -> None:
    signal.signal(signal.SIGINT, handle_sigint)

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,           # we commit explicitly after processing
    })
    consumer.subscribe([TOPIC])
    print(f"Subscribed to {TOPIC} as group '{GROUP_ID}'\n")

    processed = 0

    try:
        while running:
            msg = consumer.poll(timeout=1.0)   # blocks up to 1s waiting for a message

            if msg is None:
                continue
            if msg.error():
                # PARTITION_EOF is informational — not a real error
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[ERROR] {msg.error()}", file=sys.stderr)
                continue

            event = json.loads(msg.value())

            # ── your processing logic goes here ──────────────────────────
            print(
                f"  partition={msg.partition()}  offset={msg.offset()}"
                f"  company={event['company_id']}"
                f"  tx={event['transaction_id'][:8]}..."
                f"  amount=${event['amount']}"
            )
            # ─────────────────────────────────────────────────────────────

            # Commit AFTER successful processing — not before
            consumer.commit(message=msg, asynchronous=False)
            processed += 1

    finally:
        consumer.close()                       # triggers clean rebalance
        print(f"\n[DONE] Consumed {processed} messages")


if __name__ == "__main__":
    run()
