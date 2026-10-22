"""
Lab 00 — Create all Kafka topics for the lab.

Run once after 'make up':  python lab/00_setup/init_topics.py

Topic design decisions worth understanding at Staff level:

  partitions
    Determines maximum consumer parallelism. 6 partitions = up to 6 consumers
    in the same group can work in parallel. More partitions = more parallelism
    but also more broker overhead and rebalance time.

  replication.factor
    1 here (single broker). In production: 3, and min.insync.replicas=2 so a
    leader failure doesn't stall writes.

  retention.ms
    How long Kafka stores messages. Kafka is NOT a database — expired messages
    are gone. Size-based retention (retention.bytes) can also cap storage.

  cleanup.policy=compact
    Instead of delete (time-based), keep only the latest value per message key.
    Use for event sourcing / changelog topics where you only care about current state.

  message.timestamp.type=CreateTime
    Timestamp set by the producer. Used by Structured Streaming watermarks and
    time-based partitioners. LogAppendTime uses broker receipt time — less useful
    for event-time windowing.
"""
import time
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:19092"

TOPICS = [
    # Main event stream — Lab 01, 02, 03, 05
    NewTopic(
        "transactions.raw",
        num_partitions=6,
        replication_factor=1,
        config={
            "retention.ms":              str(7 * 24 * 60 * 60 * 1000),  # 7 days
            "cleanup.policy":            "delete",
            "message.timestamp.type":    "CreateTime",
            "compression.type":          "lz4",
        },
    ),
    # Enriched stream produced by Lab 02 EOS consumer
    NewTopic(
        "transactions.enriched",
        num_partitions=6,
        replication_factor=1,
        config={
            "retention.ms":    str(7 * 24 * 60 * 60 * 1000),
            "cleanup.policy":  "delete",
        },
    ),
    # Dead-letter queue — Lab 05
    # Single partition: full ordering so ops teams can investigate failures in sequence
    NewTopic(
        "transactions.dlq",
        num_partitions=1,
        replication_factor=1,
        config={
            "retention.ms":    str(30 * 24 * 60 * 60 * 1000),  # 30 days for investigation
            "cleanup.policy":  "delete",
        },
    ),
]


def wait_for_kafka(retries: int = 20) -> AdminClient:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for i in range(retries):
        try:
            admin.list_topics(timeout=3)
            print("[OK] Kafka is ready")
            return admin
        except Exception:
            print(f"[WAIT] Kafka not ready yet ({i + 1}/{retries})...")
            time.sleep(3)
    raise RuntimeError("Kafka did not become ready in time")


def create_topics() -> None:
    admin = wait_for_kafka()
    existing = set(admin.list_topics(timeout=5).topics.keys())

    to_create = [t for t in TOPICS if t.topic not in existing]
    if not to_create:
        print("[SKIP] All topics already exist")
        return

    results = admin.create_topics(to_create)
    for topic, future in results.items():
        try:
            future.result()
            print(f"[CREATED] {topic}")
        except Exception as e:
            print(f"[ERROR] {topic}: {e}")


if __name__ == "__main__":
    create_topics()
    print("\nTopics ready. Start with:  make lab-01-produce")
