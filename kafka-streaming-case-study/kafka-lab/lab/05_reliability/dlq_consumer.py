"""
Lab 05 — Reliability: Dead Letter Queue (DLQ) pattern.

The problem with silent drops
  A naive consumer that catches all exceptions and continues silently loses data.
  You won't know until a downstream report is missing records — usually hours
  or days later, and with no way to replay.

The DLQ pattern
  Classify failures into two types:

  TransientError  — infrastructure hiccup, downstream timeout, momentary unavailability.
                    Retry with exponential backoff (up to MAX_RETRIES).
                    If all retries exhaust → send to DLQ anyway.

  ProcessingError — bad data, schema mismatch, business rule violation.
                    No amount of retrying will fix it. Send to DLQ immediately.

  The DLQ message carries the original payload + failure metadata:
    original_topic / partition / offset — so you can find the source message
    error_type / error_message          — what went wrong
    attempt                             — how many retries were burned

  Downstream teams can:
    - Fix the root cause
    - Replay from the DLQ topic (it has a 30-day retention)
    - Build alerting on DLQ topic consumer lag growing unexpectedly

Staff-level nuance — DLQ is not a junk drawer
  If DLQ volume grows, it is a signal: either your upstream is sending bad data
  (coordinate a fix) or your validation rules are too strict (revisit them).
  Treat DLQ lag as an SLA metric, not a background process.
"""
import json
import random
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, Producer

BOOTSTRAP    = "localhost:19092"
SOURCE_TOPIC = "transactions.raw"
DLQ_TOPIC    = "transactions.dlq"
GROUP_ID     = "lab05-dlq-consumer"
MAX_RETRIES  = 3

running = True


def handle_sigint(sig, frame):
    global running
    print("\n[SHUTDOWN] stopping...")
    running = False


class ProcessingError(Exception):
    """Permanent failure — skip retries, send straight to DLQ."""


class TransientError(Exception):
    """Retriable failure — try up to MAX_RETRIES with backoff."""


def process(event: dict) -> dict:
    if event.get("amount", 0) < 0:
        raise ProcessingError(f"negative amount: {event['amount']}")

    # 10% random transient failure — simulates downstream timeouts
    if random.random() < 0.10:
        raise TransientError("simulated downstream timeout")

    return {**event, "processed": True}


def to_dlq(producer: Producer, msg, error: Exception, attempt: int) -> None:
    payload = {
        "original_topic":     msg.topic(),
        "original_partition": msg.partition(),
        "original_offset":    msg.offset(),
        "error_type":         type(error).__name__,
        "error_message":      str(error),
        "attempt":            attempt,
        "original_value":     json.loads(msg.value()),
    }
    producer.produce(DLQ_TOPIC, key=msg.key(), value=json.dumps(payload).encode())
    producer.poll(0)
    print(
        f"  [DLQ]  offset={msg.offset()}  error={type(error).__name__}: {error}"
    )


def run() -> None:
    signal.signal(signal.SIGINT, handle_sigint)

    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    dlq = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([SOURCE_TOPIC])

    stats = {"ok": 0, "dlq": 0, "retried": 0}
    print(f"DLQ consumer running on {SOURCE_TOPIC}  (DLQ → {DLQ_TOPIC})\n")

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[ERROR] {msg.error()}", file=sys.stderr)
                continue

            event   = json.loads(msg.value())
            done    = False

            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    process(event)
                    print(
                        f"  [OK]   offset={msg.offset()}"
                        f"  tx={event['transaction_id'][:8]}..."
                    )
                    done = True
                    stats["ok"] += 1
                    break

                except TransientError as e:
                    stats["retried"] += 1
                    if attempt < MAX_RETRIES:
                        wait = 0.1 * (2 ** attempt)       # 0.2s → 0.4s → 0.8s
                        print(
                            f"  [RETRY] attempt={attempt}/{MAX_RETRIES}"
                            f"  wait={wait:.1f}s  error={e}"
                        )
                        time.sleep(wait)
                    else:
                        to_dlq(dlq, msg, e, attempt)
                        stats["dlq"] += 1
                        done = True
                    break

                except ProcessingError as e:
                    to_dlq(dlq, msg, e, attempt)
                    stats["dlq"] += 1
                    done = True
                    break

            if done:
                consumer.commit(message=msg, asynchronous=False)

    finally:
        dlq.flush()
        consumer.close()
        print(f"\n[STATS] {stats}")


if __name__ == "__main__":
    run()
