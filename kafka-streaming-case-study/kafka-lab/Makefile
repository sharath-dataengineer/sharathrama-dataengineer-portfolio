PYTHON := python3
KAFKA_HOME       := $(HOME)/kafka
KAFKA_PROPERTIES := $(KAFKA_HOME)/config/kraft/server.properties

.PHONY: help build up down ps logs install \
        kafka-init kafka-start kafka-stop kafka-status \
        topics \
        lab-01-produce lab-01-consume \
        lab-02-produce lab-02-eos \
        lab-03-sink lab-03-verify lab-03-sink-enterprise \
        lab-04-register lab-04-seed lab-04-consume \
        lab-05-dlq lab-05-lag \
        lab-06-schema lab-06-produce lab-06-bronze lab-06-silver lab-06-gold lab-06-verify \
        connect-restart stop-all clean

# ─── Help ───────────────────────────────────────────────────────────────────

help:
	@echo ""
	@echo "  Kafka Ingestion Lab — local stack, no approvals needed"
	@echo ""
	@echo "  NATIVE KAFKA (brew install kafka — no Docker needed for broker)"
	@echo "    make kafka-init    One-time: format KRaft storage"
	@echo "    make kafka-start   Start Kafka broker (localhost:19092)"
	@echo "    make kafka-stop    Stop Kafka broker"
	@echo "    make kafka-status  Show broker status"
	@echo ""
	@echo "  DOCKER (postgres + minio only — broker runs natively)"
	@echo "    make up-infra      Start postgres + minio (no Kafka image needed)"
	@echo "    make down          Stop and wipe docker volumes"
	@echo "    make ps            Show running containers"
	@echo ""
	@echo "  SETUP"
	@echo "    make install       Install Python dependencies"
	@echo "    make topics        Create all Kafka topics (run after kafka-start)"
	@echo ""
	@echo "  LABS"
	@echo "    make lab-01-produce   Lab 01 — produce 100 events to transactions.raw"
	@echo "    make lab-01-consume   Lab 01 — consume from transactions.raw  (Ctrl+C to stop)"
	@echo "    make lab-02-produce   Lab 02 — transactional producer (exactly-once write)"
	@echo "    make lab-02-eos       Lab 02 — EOS consume-transform-produce loop"
	@echo "    make lab-03-sink          Lab 03 — register S3 sink → MinIO (offline)"
	@echo "    make lab-03-verify        Lab 03 — check files landed in MinIO"
	@echo "    make lab-03-sink-enterprise   Lab 03 — register S3 sink → Enterprise data lake (us-west-2)"
	@echo "    make connect-restart      Restart Connect after refreshing DDE credentials"
	@echo "    make lab-04-register  Lab 04 — register Debezium CDC connector"
	@echo "    make lab-04-seed      Lab 04 — run DML changes on Postgres to trigger CDC"
	@echo "    make lab-04-consume   Lab 04 — consume CDC events from Kafka"
	@echo "    make lab-05-dlq       Lab 05 — consumer with DLQ routing + retry backoff"
	@echo "    make lab-05-lag       Lab 05 — live consumer lag monitor"
	@echo ""
	@echo "  LAB 06: MEDALLION (industry-standard by layer)"
	@echo "    make lab-06-schema    Register Avro schema in Schema Registry"
	@echo "    make lab-06-produce   Produce Avro events (schema-registered)"
	@echo "    make lab-06-bronze    Register Parquet S3 sink (Bronze layer)"
	@echo "    make lab-06-silver    Run Bronze → Silver transform (DQ + dedup)"
	@echo "    make lab-06-gold      Run Silver → Gold aggregation (metrics)"
	@echo "    make lab-06-verify    Show row counts + schema across all layers"
	@echo ""
	@echo "  UIs  (open after 'make up')"
	@echo "    Kafka UI  : http://localhost:8080"
	@echo "    MinIO     : http://localhost:9001  (minioadmin / minioadmin)"
	@echo "    Connect   : http://localhost:8083/connectors"
	@echo ""

# ─── Native Kafka (brew) ─────────────────────────────────────────────────────

kafka-init:
	@echo "Formatting KRaft storage (one-time setup)..."
	@KAFKA_CLUSTER_ID=$$($(KAFKA_HOME)/bin/kafka-storage.sh random-uuid) && \
	  $(KAFKA_HOME)/bin/kafka-storage.sh format -t $$KAFKA_CLUSTER_ID -c $(KAFKA_PROPERTIES) && \
	  echo "[OK] Storage formatted. Run 'make kafka-start'."

kafka-start:
	@echo "Starting Kafka broker..."
	@$(KAFKA_HOME)/bin/kafka-server-start.sh -daemon $(KAFKA_PROPERTIES)
	@echo "  Waiting for broker on localhost:19092..."
	@until $(KAFKA_HOME)/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:19092 > /dev/null 2>&1; \
	  do printf '.'; sleep 2; done
	@echo ""
	@echo "  [OK] Kafka ready. Run 'make topics' then 'make lab-01-stream'."

kafka-stop:
	@$(KAFKA_HOME)/bin/kafka-server-stop.sh
	@echo "  [OK] Kafka stopped."

kafka-status:
	@$(KAFKA_HOME)/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:19092 > /dev/null 2>&1 \
	  && echo "  broker: REACHABLE at localhost:19092" \
	  || echo "  broker: NOT reachable"

# ─── Docker infra (postgres + minio only) ────────────────────────────────────

up-infra:
	docker compose up -d postgres minio minio-setup
	@echo "  [OK] Postgres + MinIO started."

# ─── Setup ──────────────────────────────────────────────────────────────────

install:
	$(PYTHON) -m pip install -r requirements.txt

build:
	docker compose build kafka-connect

up:
	docker compose up -d
	@echo ""
	@echo "  Waiting for Kafka broker to be ready..."
	@until $(KAFKA_HOME)/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:19092 > /dev/null 2>&1; \
	  do printf '.'; sleep 2; done
	@echo ""
	@echo "  [OK] Kafka ready. Run 'make topics' to create topics."
	@echo "  [OK] Kafka UI: http://localhost:8080"

down:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f

topics:
	$(PYTHON) lab/00_setup/init_topics.py

# ─── Lab 01: Basic capture ───────────────────────────────────────────────────

lab-01-produce:
	$(PYTHON) lab/01_basic_capture/producer.py

# Runs continuously at 10 events/sec until Ctrl+C — watch volume grow in Kafka UI
lab-01-stream:
	$(PYTHON) lab/01_basic_capture/producer.py --stream

# Custom rate: make lab-01-stream-fast  (50 events/sec)
lab-01-stream-fast:
	$(PYTHON) lab/01_basic_capture/producer.py --stream --rate 50

lab-01-consume:
	$(PYTHON) lab/01_basic_capture/consumer.py

# ─── Lab 02: Exactly-once semantics ─────────────────────────────────────────

lab-02-produce:
	$(PYTHON) lab/02_exactly_once/transactional_producer.py

lab-02-eos:
	$(PYTHON) lab/02_exactly_once/idempotent_consumer.py

# ─── Lab 03: Kafka → S3 sink ─────────────────────────────────────────────────

lab-03-sink:
	$(PYTHON) lab/03_s3_sink/python_s3_sink.py

lab-03-verify:
	$(PYTHON) lab/03_s3_sink/verify_s3.py

# Enterprise S3 variant — writes to your data lake bucket in us-west-2
# Refresh DDE creds first, then: make lab-03-sink-enterprise
# To use emr_ops profile: AWS_PROFILE=emr_ops make lab-03-sink-enterprise
lab-03-sink-enterprise:
	$(PYTHON) lab/03_s3_sink/enterprise_s3_sink.py

# Restart Connect after refreshing DDE credentials
connect-restart:
	docker compose restart kafka-connect
	@echo "Connect restarting — wait ~30s then check: http://localhost:8083/connectors"

# ─── Lab 04: CDC with Debezium ───────────────────────────────────────────────

lab-04-register:
	$(PYTHON) lab/04_cdc/register_debezium.py

lab-04-seed:
	docker exec -i postgres psql -U postgres -d lab < lab/04_cdc/changes.sql

lab-04-consume:
	$(PYTHON) lab/04_cdc/cdc_consumer.py

# ─── Lab 05: Reliability ────────────────────────────────────────────────────

lab-05-dlq:
	$(PYTHON) lab/05_reliability/dlq_consumer.py

lab-05-lag:
	$(PYTHON) lab/05_reliability/consumer_lag_monitor.py

# ─── Lab 06: Medallion ──────────────────────────────────────────────────────

lab-06-schema:
	cd lab/06_medallion && $(PYTHON) schema.py

lab-06-produce:
	cd lab/06_medallion && $(PYTHON) avro_producer.py

lab-06-bronze:
	cd lab/06_medallion && $(PYTHON) bronze_connector.py

lab-06-silver:
	cd lab/06_medallion && $(PYTHON) silver_transform.py

lab-06-gold:
	cd lab/06_medallion && $(PYTHON) gold_aggregate.py

lab-06-verify:
	cd lab/06_medallion && $(PYTHON) verify_layers.py

# ─── Stop everything ────────────────────────────────────────────────────────

stop-all:
	@pkill -f "kafka.Kafka" 2>/dev/null && echo "  [OK] Kafka stopped" || echo "  Kafka was not running"
	@pkill -f "kafdrop.jar" 2>/dev/null && echo "  [OK] Kafdrop stopped" || echo "  Kafdrop was not running"
	@docker compose down 2>/dev/null && echo "  [OK] Docker stopped" || echo "  Docker was not running"
	@echo "  All processes stopped."

# ─── Cleanup ────────────────────────────────────────────────────────────────

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null; true
	find . -type f -name "*.pyc" -delete 2>/dev/null; true
