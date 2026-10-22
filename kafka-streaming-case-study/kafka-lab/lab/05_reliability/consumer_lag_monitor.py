"""
Lab 05 — Reliability: Consumer Lag Monitor.

Consumer lag = (latest offset in topic) - (committed offset of consumer group)
             = number of messages waiting to be processed.

Why lag is the primary SLA signal
  Lag = 0        consumer is caught up — healthy
  Lag > 0, flat  consumer is slower than producer but not falling further behind
  Lag growing    consumer cannot keep up — needs scaling or investigation

What consumer_group_metadata vs watermarks gives you
  high_watermark  = latest offset written to partition (from broker metadata)
  committed_offset = last offset the consumer group confirmed processed
  lag             = hwm - committed

Tips for production lag alerting
  - Alert threshold should account for normal producer bursts (e.g., lag > 100K
    for more than 5 minutes, not just a single spike)
  - Aggregate lag hides partition skew — one hot partition at 1M lag with five
    others at 0 shows 200K average but is actually a bottleneck
  - Time-to-process (lag / consumer throughput) is more actionable than raw count
    1M records of 10 bytes processes in seconds; 1M records of 1MB may take hours

Run this while you run any other lab consumer to watch lag in real time.
"""
import sys
import time

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient

BOOTSTRAP      = "localhost:19092"
TOPIC          = "transactions.raw"
CONSUMER_GROUP = "lab01-consumer-group"
POLL_INTERVAL  = 5   # seconds


def get_lag(bootstrap: str, group_id: str, topic: str) -> dict[int, dict]:
    """Return per-partition lag for a consumer group on a topic."""

    # Use a throwaway group to query watermarks — don't pollute the real group's offsets
    probe = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id":          f"_lag-probe-{int(time.time())}",
        "enable.auto.commit": False,
    })

    admin = AdminClient({"bootstrap.servers": bootstrap})

    # Get partition list
    meta       = admin.list_topics(topic=topic, timeout=5)
    partitions = sorted(meta.topics[topic].partitions.keys())
    tps        = [TopicPartition(topic, p) for p in partitions]

    # High-water marks (latest offset per partition)
    hwms = {}
    for tp in tps:
        _, hwm = probe.get_watermark_offsets(tp, timeout=5)
        hwms[tp.partition] = hwm

    # Committed offsets for the real consumer group
    committed_tps = probe.committed(tps, timeout=5)
    committed     = {
        ctp.partition: max(ctp.offset, 0)   # offset=-1001 means "never committed"
        for ctp in committed_tps
    }

    probe.close()

    return {
        p: {
            "hwm":       hwms.get(p, 0),
            "committed": committed.get(p, 0),
            "lag":       max(0, hwms.get(p, 0) - committed.get(p, 0)),
        }
        for p in partitions
    }


def run() -> None:
    print(f"Consumer lag monitor")
    print(f"  topic={TOPIC}  group={CONSUMER_GROUP}  interval={POLL_INTERVAL}s")
    print(f"  (Run 'make lab-01-produce' and 'make lab-01-consume' to see lag change)\n")

    try:
        while True:
            try:
                partitions = get_lag(BOOTSTRAP, CONSUMER_GROUP, TOPIC)
            except Exception as e:
                print(f"[ERROR] {e}", file=sys.stderr)
                time.sleep(POLL_INTERVAL)
                continue

            total = sum(p["lag"] for p in partitions.values())
            print(f"[LAG] total={total:,}")

            for p_id, stats in sorted(partitions.items()):
                bar    = "█" * min(30, stats["lag"] // max(total // 30, 1)) if total > 0 else ""
                status = "CAUGHT UP" if stats["lag"] == 0 else f"behind by {stats['lag']:,}"
                print(
                    f"  p{p_id}  hwm={stats['hwm']:>6,}  committed={stats['committed']:>6,}"
                    f"  lag={stats['lag']:>6,}  {bar}  {status}"
                )
            print()
            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        print("\n[DONE]")


if __name__ == "__main__":
    run()
