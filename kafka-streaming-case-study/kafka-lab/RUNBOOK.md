# Kafka Streaming Lab — Setup & Run Guide

A hands-on lab for building and running a Kafka streaming pipeline locally — no cloud account required for most labs. Covers real-time ingestion, exactly-once semantics, S3 sink, CDC, dead-letter queues, and a Medallion architecture.

---

## What you will build

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         LOCAL KAFKA LAB STACK                               │
└─────────────────────────────────────────────────────────────────────────────┘

  DATA SOURCES
  ┌──────────────────┐    ┌──────────────────┐
  │  Python Producer │    │  Postgres (CDC)  │
  │  synthetic txns  │    │  Docker port 5432│
  │  10 events/sec   │    │  wal_level=logical│
  └────────┬─────────┘    └────────┬─────────┘
           │ produce()             │ Debezium connector
           ▼                       ▼
  ┌─────────────────────────────────────────────────────┐
  │              KAFKA BROKER  (KRaft, no ZooKeeper)    │
  │              Binary tarball — runs natively on Mac  │
  │              localhost:19092                        │
  │                                                     │
  │   Topics:                                           │
  │   ├── transactions.raw        (6 partitions)        │
  │   ├── transactions.enriched   (EOS output)          │
  │   └── transactions.dlq        (dead letters)        │
  └──────────┬──────────────────────────────────────────┘
             │ consume
     ┌───────┼────────────────────┐
     ▼       ▼                    ▼
  ┌──────┐ ┌──────────────┐  ┌──────────────────────────┐
  │Lab 01│ │Lab 02 — EOS  │  │Lab 03 — S3 Sink          │
  │Basic │ │Exactly-once  │  │Python batch consumer     │
  │print │ │consume→enrich│  │100 msgs or 30s → flush   │
  │      │ │→ produce     │  │Snappy Parquet            │
  └──────┘ └──────────────┘  └──────┬───────────────────┘
                                     │
                          ┌──────────┴──────────────┐
                          ▼                         ▼
               ┌─────────────────┐      ┌──────────────────────┐
               │   MinIO         │      │   AWS S3             │
               │   Local Docker  │      │   (optional)         │
               │   localhost:19000│     │   your bucket        │
               │   Console:19001 │      │   Hive-partitioned   │
               └─────────────────┘      └──────────────────────┘

  OBSERVABILITY
  ┌────────────────────────────────────────┐
  │  Kafdrop UI  — single JAR, no Docker   │
  │  http://localhost:9080                 │
  │  Topics / Messages / Consumer Lag      │
  └────────────────────────────────────────┘
```

---

## Prerequisites

| Requirement | Version | Notes |
|-------------|---------|-------|
| macOS | Any recent | Linux works too — adjust paths |
| Java | 17+ | `java -version` to check. Install Temurin if missing |
| Python | 3.8+ | `python3 --version` |
| Docker | Any | Only needed for MinIO + Postgres. Rancher Desktop works |

Install Python dependencies:
```bash
cd kafka-lab
pip install -r requirements.txt
```

---

## Tools in this stack

| Tool | Version | How to get | Purpose |
|------|---------|------------|---------|
| Apache Kafka | 3.8.1 | Binary tarball (see below) | Broker in KRaft mode — no ZooKeeper |
| Python | 3.x | Pre-installed | Producer / consumer scripts |
| confluent-kafka | latest | pip | Kafka client library |
| boto3 | latest | pip | S3 writes (MinIO + AWS) |
| pandas + pyarrow | latest | pip | Parquet serialization |
| MinIO | latest | Docker | Local S3-compatible object store |
| Postgres | 16 | Docker | CDC source (Lab 04) |
| Kafdrop | 4.0.2 | JAR from GitHub | Kafka UI — no Docker needed |

---

## One-time setup

### 1. Install Kafka (binary tarball)

> **Why not `brew install kafka`?** Homebrew compiles from source and has external dependencies that can fail on restricted networks. The Apache tarball is self-contained and always works.

```bash
curl -L https://downloads.apache.org/kafka/3.8.1/kafka_2.13-3.8.1.tgz | tar -xz -C ~/
mv ~/kafka_2.13-3.8.1 ~/kafka
```

### 2. Format KRaft storage (run once per machine)

Kafka 3.x uses KRaft — a built-in consensus protocol that replaces ZooKeeper. You need to format the log directory once before first use:

```bash
cd kafka-lab
make kafka-init
```

### 3. Download Kafdrop UI

Kafdrop is a lightweight Kafka UI that runs as a single JAR — no Docker, no setup:

```bash
curl -L https://github.com/obsidiandynamics/kafdrop/releases/download/4.0.2/kafdrop-4.0.2.jar \
  -o ~/kafdrop.jar
```

---

## Port reference

This lab uses non-default ports to avoid conflicts with common local services:

| Service | Default | This lab | Why remapped |
|---------|---------|----------|--------------|
| Kafka broker | 9092 | **19092** | Avoids conflict with other local services |
| Kafka controller | 9093 | **19093** | Paired with broker remap |
| MinIO S3 API | 9000 | **19000** | Port 9000 is used by many tools |
| MinIO Console | 9001 | **19001** | Paired with API remap |

> **VPN users:** If you're on a corporate VPN, standard ports like 9092 and 9000 may be intercepted even for localhost traffic. You'll see a connection *timeout* instead of *connection refused*. These remapped ports avoid that. Test with: `nc -zv -w3 127.0.0.1 <port>` — timeout means blocked, refused means nothing is listening.

---

## Starting the stack

Open three terminal tabs. Keep them open while you work.

### Tab 1 — Kafka broker

```bash
cd kafka-lab
make kafka-start
```

Wait for: `[OK] Kafka ready.`

First time only — create topics:
```bash
make topics
```

### Tab 2 — MinIO (local S3)

Only needed for Labs 03, 04, and 06. Skippable if you have an AWS bucket.

```bash
cd kafka-lab
make up-infra
```

MinIO console → http://localhost:19001
Login: `minioadmin` / `minioadmin`

### Tab 3 — Kafdrop UI (optional)

Great for watching messages and consumer lag in real time.

```bash
java -jar ~/kafdrop.jar \
  --kafka.brokerConnect=localhost:19092 \
  --server.port=9080 \
  --management.server.port=9081
```

Open → http://localhost:9080

---

## Labs

### Lab 01 — Basic capture

Produce synthetic payment transactions to Kafka and consume them.

```bash
make lab-01-stream      # produce ~10 events/sec — watch in Kafdrop
make lab-01-consume     # consume and print to terminal (Ctrl+C to stop)
```

**What to observe:** Open Kafdrop → `transactions.raw` → Messages. Watch the offset counter climb in real time.

**Key concept:** Messages are keyed by `company_id` — all events for the same company always land on the same partition, giving you per-company ordering without a single-partition bottleneck.

---

### Lab 02 — Exactly-once semantics

```bash
make lab-02-produce     # transactional producer — writes atomically
make lab-02-eos         # idempotent consumer — reads without duplicates
```

**What to observe:** Kill the producer mid-run with Ctrl+C. Restart it. The consumer will not see partial batches or duplicates — the transaction either committed fully or not at all.

---

### Lab 03 — Kafka → S3 sink

Consume from Kafka and write Snappy-compressed Parquet files to S3, partitioned by date and hour (Hive-compatible — queryable directly by Athena or Spark).

**Option A — Local MinIO (no AWS account needed):**
```bash
make lab-03-sink        # writes to MinIO at localhost:19000
make lab-03-verify      # list files and print a sample row
```

Check files in MinIO console → http://localhost:19001 → `kafka-sink` bucket.

**Option B — AWS S3:**

Edit `lab/03_s3_sink/enterprise_s3_sink.py` and set your bucket and AWS profile:
```python
AWS_PROFILE = "your-aws-profile"
BUCKET      = "your-bucket-name"
PREFIX      = "kafka-lab"
```
Then:
```bash
make lab-03-sink-enterprise
```

**Data flow:**
```
Producer
  │  JSON: {transaction_id, company_id, product_code, amount, tx_type, event_ts}
  ▼
transactions.raw  (6 partitions)
  │
  │  Python S3 sink consumer
  │  ├── accumulate messages into batch
  │  ├── flush after 100 messages OR 30 seconds
  │  ├── serialize → Snappy Parquet via pyarrow
  │  ├── PUT to S3
  │  └── commit offset only AFTER S3 write succeeds  ← at-least-once guarantee
  ▼
s3://your-bucket/kafka-lab/
  └── date=2026-06-28/
      └── hour=17/
          ├── batch-000001.parquet   (~10 KB each)
          ├── batch-000002.parquet
          └── ...
```

**Delivery guarantee:**

| Guarantee | How |
|-----------|-----|
| At-least-once | Offsets committed only after `put_object` succeeds |
| Idempotent writes | Monotonic `batch-NNNNNN` filename — safe to reprocess |
| Crash recovery | On restart, consumer replays from last committed offset |

---

### Lab 04 — CDC with Debezium

Capture every INSERT, UPDATE, and DELETE from Postgres as a Kafka event, in real time.

Requires Docker (`make up-infra` must be running).

```bash
make lab-04-register    # register Debezium connector — starts reading Postgres WAL
make lab-04-seed        # run INSERT/UPDATE/DELETE on Postgres to generate CDC events
make lab-04-consume     # consume and print the change events from Kafka
```

**What to observe:** Each row change in Postgres appears as a Kafka message with `op: c` (create), `op: u` (update), or `op: d` (delete), plus before/after snapshots of the row.

---

### Lab 05 — Reliability (DLQ + consumer lag)

```bash
make lab-05-dlq         # consumer that routes bad messages to a dead-letter queue
make lab-05-lag         # live consumer lag monitor — prints lag per partition
```

**What to observe:** Malformed messages go to `transactions.dlq` instead of crashing the consumer. The lag monitor shows how far behind each consumer group is in real time.

---

### Lab 06 — Medallion Architecture (Bronze / Silver / Gold)

Industry-standard data lake pattern. Three layers, each adding more quality and structure.

Requires Docker (`make up-infra` must be running).

```bash
make lab-06-schema      # register Avro schema in Schema Registry
make lab-06-produce     # produce Avro-encoded events (schema-validated)
make lab-06-bronze      # sink raw events → Bronze (append-only Parquet)
make lab-06-silver      # Bronze → Silver: apply DQ rules + deduplicate
make lab-06-gold        # Silver → Gold: aggregate totals and averages
make lab-06-verify      # print row counts + schema for all three layers
```

**Layer structure in MinIO:**
```
kafka-sink/
├── bronze/date=.../hour=.../   ← raw, every event, never modified
├── silver/date=.../hour=.../   ← cleaned, deduped, DQ-checked
└── gold/date=.../              ← aggregated: totals, averages per product/company
```

**Why three layers?**
- **Bronze** = source of truth. Never delete, never modify.
- **Silver** = safe to query. Bad data filtered, duplicates removed.
- **Gold** = fast to query. Pre-aggregated for dashboards and reports.

---

## Stopping everything

```bash
make stop-all
```

Stops Kafka, Kafdrop, and Docker in one shot.

Or individually:
```bash
make kafka-stop    # Kafka broker only
make down          # Docker (MinIO + Postgres) — also wipes volumes
# Kafdrop: Ctrl+C in its terminal tab
```

---

## Troubleshooting

**`make: No rule to make target`**
You're in the wrong directory. Always run `make` from inside `kafka-lab/`.

**`Ctrl+Z` instead of `Ctrl+C`**
`Ctrl+Z` *suspends* a process — it keeps running in the background. Always use `Ctrl+C` to stop. If you accidentally hit Ctrl+Z, recover with:
```bash
pkill -9 -f kafka-server-start
```

**Port times out (not "connection refused")**
Something is intercepting that port (firewall, VPN, or another app). Diagnose:
```bash
nc -zv -w3 127.0.0.1 <port>
# timeout        → port is being intercepted — remap to 1xxxx
# connection refused → nothing is listening — start the service
```

**Kafka won't start — "Address already in use"**
A previous instance is still running:
```bash
pkill -9 -f kafka.Kafka && sleep 2 && make kafka-start
```

---

## Key file locations

| File | Purpose |
|------|---------|
| `~/kafka/` | Kafka binary |
| `~/kafka/config/kraft/server.properties` | Broker config (ports, log dir) |
| `~/kafka/logs/kafkaServer.out` | Broker startup log — check here if it won't start |
| `~/kafdrop.jar` | Kafdrop UI |
| `lab/01_basic_capture/` | Lab 01 producer + consumer |
| `lab/02_exactly_once/` | Lab 02 transactional producer + idempotent consumer |
| `lab/03_s3_sink/` | Lab 03 Python S3 sink (MinIO + AWS variants) |
| `lab/04_cdc/` | Lab 04 Debezium CDC |
| `lab/05_reliability/` | Lab 05 DLQ consumer + lag monitor |
| `lab/06_medallion/` | Lab 06 Bronze / Silver / Gold pipeline |
