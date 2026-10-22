"""
Lab 02 — Exactly-once: Transactional Producer.

The problem with a plain retrying producer
  If the broker crashes after writing but before sending the ACK, the producer
  retries and the message lands twice. At scale this means duplicate transactions
  in your analytics sink — a category of bug that is very hard to detect.

The two-layer solution
  Layer 1 — Idempotent producer (enable.idempotence=True)
    The broker assigns each producer a PID and tracks sequence numbers per
    partition. A retry with the same sequence number is silently deduplicated
    by the broker. This eliminates at-most-once → at-least-once risk.

  Layer 2 — Transactions (transactional.id)
    Wraps multiple produce() calls into an atomic unit. All messages in a
    transaction are either all committed or all aborted — consumers with
    isolation.level=read_committed never see a partial write.
    transactional.id must be stable per producer instance across restarts
    (it is the key used for recovery from an in-progress transaction).

This script writes to two topics atomically. Batch 2 is intentionally aborted
to show what happens when a transaction is rolled back — check Kafka UI after
running and confirm transactions.enriched has no entry for the aborted batch.
"""
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP      = "localhost:19092"
RAW_TOPIC      = "transactions.raw"
ENRICHED_TOPIC = "transactions.enriched"


def make_event(company_id: str) -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "company_id":     company_id,
        "product_code":   random.choice(["TT", "QB", "PAYROLL"]),
        "amount":         round(random.uniform(10.0, 500.0), 2),
        "event_ts":       datetime.now(timezone.utc).isoformat(),
    }


def enrich(event: dict) -> dict:
    return {
        **event,
        "risk_score": round(random.uniform(0.0, 1.0), 4),
        "enriched":   True,
    }


def run(n_batches: int = 5) -> None:
    producer = Producer({
        "bootstrap.servers":                    BOOTSTRAP,
        "enable.idempotence":                   True,
        # stable ID — broker uses this to recover an in-progress txn on restart
        "transactional.id":                     "lab02-txn-producer-1",
        "acks":                                 "all",
        "max.in.flight.requests.per.connection": 5,   # max allowed with idempotence
    })

    producer.init_transactions()
    print(f"Producing {n_batches} transactional batches...\n")

    for batch in range(n_batches):
        company_id = f"co_{random.randint(1000, 9999)}"
        event      = make_event(company_id)
        enriched   = enrich(event)

        producer.begin_transaction()
        try:
            # Write to both topics inside one transaction
            producer.produce(RAW_TOPIC,      key=company_id, value=json.dumps(event).encode())
            producer.produce(ENRICHED_TOPIC, key=company_id, value=json.dumps(enriched).encode())

            # Simulate a crash on batch 2 — watch the abort in Kafka UI
            if batch == 2:
                raise RuntimeError("Simulated mid-batch failure")

            producer.commit_transaction()
            print(
                f"[COMMITTED] batch={batch}  company={company_id}"
                f"  tx={event['transaction_id'][:8]}..."
            )

        except Exception as e:
            producer.abort_transaction()
            print(f"[ABORTED]   batch={batch}  reason={e}")

        time.sleep(0.3)

    producer.flush()
    print("\n[DONE] — open Kafka UI and confirm batch 2 has no record in transactions.enriched")


if __name__ == "__main__":
    run()
