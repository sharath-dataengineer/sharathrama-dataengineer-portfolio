"""
Lab 01 — Producer: publish events to a Kafka topic.

Two modes:
  Batch (default)    — sends N events then exits
  Stream (--stream)  — runs until Ctrl+C, prints a live throughput summary
                       every 5 seconds so you can watch the topic grow in Kafka UI

Key concepts:

  Message key
    Kafka guarantees ordering within a partition, not across partitions.
    By keying on company_id, all events for the same company always land on
    the same partition — giving you per-company ordering without a single
    partition bottleneck.

  Delivery callbacks
    produce() is async by default. The callback fires (via poll()) when the
    broker acknowledges the write. Without poll() the callback queue backs up
    in memory — call poll(0) periodically to drain it.

  flush()
    Blocks until all in-flight messages are acknowledged. Always call before
    your process exits, or you will silently lose the tail of your data.

  acks='all'
    The producer waits for all in-sync replicas to acknowledge before
    considering the write successful. Slowest but safest. acks=1 (leader only)
    is faster but risks data loss if the leader crashes before replication.
"""
import json
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP = "localhost:19092"
TOPIC     = "transactions.raw"

PRODUCT_CODES = ["TT", "QB", "MINT", "PAYROLL", "PAYMENTS"]
TX_TYPES      = ["PURCHASE", "REFUND", "VOID", "ADJUSTMENT"]

running = True


def handle_sigint(*_):
    global running
    print("\n[SHUTDOWN] Ctrl+C — flushing remaining messages...")
    running = False


def make_event() -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "company_id":     f"co_{random.randint(1000, 9999)}",
        "product_code":   random.choice(PRODUCT_CODES),
        "amount":         round(random.uniform(10.0, 500.0), 2),
        "tx_type":        random.choice(TX_TYPES),
        "event_ts":       datetime.now(timezone.utc).isoformat(),
    }


def run_batch(producer: Producer, n: int = 100, delay_s: float = 0.05) -> None:
    """Send exactly N events then exit."""
    print(f"[BATCH] Producing {n} events to '{TOPIC}'...\n")

    for i in range(n):
        event = make_event()
        producer.produce(
            TOPIC,
            key=event["company_id"],
            value=json.dumps(event).encode(),
        )
        if i % 10 == 0:
            producer.poll(0)
        time.sleep(delay_s)

    producer.flush()
    print(f"\n[DONE] Produced {n} events")
    print(f"       Open Kafka UI → Topics → transactions.raw → Messages")
    print(f"       http://localhost:8080")


def run_stream(producer: Producer, rate_per_sec: int = 10) -> None:
    """
    Run continuously until Ctrl+C.
    Prints a live throughput line every 5 seconds — watch the offset
    climb in Kafka UI at http://localhost:8080 while this runs.

    rate_per_sec: events to produce per second (default 10 = 1 every 100ms)
    """
    signal.signal(signal.SIGINT, handle_sigint)

    delay_s       = 1.0 / rate_per_sec
    total         = 0
    window_count  = 0
    window_start  = time.time()
    report_every  = 5   # seconds

    print(f"[STREAM] Producing ~{rate_per_sec} events/sec to '{TOPIC}'")
    print(f"         Ctrl+C to stop\n")
    print(f"         Watch live → http://localhost:8080")
    print(f"         Topics → transactions.raw → Messages\n")

    while running:
        event = make_event()
        producer.produce(
            TOPIC,
            key=event["company_id"],
            value=json.dumps(event).encode(),
        )
        producer.poll(0)
        total         += 1
        window_count  += 1

        # Print throughput summary every report_every seconds
        elapsed = time.time() - window_start
        if elapsed >= report_every:
            actual_rate = window_count / elapsed
            print(
                f"  [{datetime.now(timezone.utc).strftime('%H:%M:%S')}]"
                f"  total={total:,} msgs"
                f"  rate={actual_rate:.1f} msg/s"
                f"  topic={TOPIC}"
            )
            window_count = 0
            window_start = time.time()

        time.sleep(delay_s)

    producer.flush()
    print(f"\n[DONE] Produced {total:,} total events")


def main() -> None:
    stream_mode  = "--stream"  in sys.argv
    rate         = int(next((sys.argv[sys.argv.index("--rate") + 1]
                             for _ in [None] if "--rate" in sys.argv), 10))
    n            = int(next((sys.argv[sys.argv.index("--n")    + 1]
                             for _ in [None] if "--n"    in sys.argv), 100))

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks":              "all",
        "retries":           5,
        "retry.backoff.ms":  200,
    })

    if stream_mode:
        run_stream(producer, rate_per_sec=rate)
    else:
        run_batch(producer, n=n)


if __name__ == "__main__":
    main()
