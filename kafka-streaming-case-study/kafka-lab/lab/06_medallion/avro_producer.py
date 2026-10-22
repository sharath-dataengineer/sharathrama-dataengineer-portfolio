"""
Lab 06 — Avro producer: schema-registered events into transactions.raw.

How it differs from the JSON producer (Lab 01)
  Lab 01: value = raw JSON bytes  — no schema, no contract
  Lab 06: value = Avro binary     — schema ID embedded in every message header
                                    (4-byte magic byte + 4-byte schema ID)

  The AvroSerializer handles:
    1. Registering (or fetching) the schema from Schema Registry
    2. Serializing the Python dict → Avro binary
    3. Prepending the Confluent wire format magic bytes

  A consumer with AvroDeserializer fetches the schema by ID and deserializes
  back to a Python dict — no schema file needed at the consumer side.

Wire format (Confluent Avro):
  [0x00] [schema_id: 4 bytes big-endian] [avro-encoded payload]

Run this instead of lab-01-produce when doing the medallion lab:
  make lab-06-produce
"""
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from schema import TRANSACTION_SCHEMA_STR

BOOTSTRAP           = "localhost:19092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
TOPIC               = "transactions.raw"

PRODUCT_CODES = ["TT", "QB", "MINT", "PAYROLL", "PAYMENTS"]
TX_TYPES      = ["PURCHASE", "REFUND", "VOID", "ADJUSTMENT"]


def make_event() -> dict:
    return {
        "transaction_id": str(uuid.uuid4()),
        "company_id":     f"co_{random.randint(1000, 9999)}",
        "product_code":   random.choice(PRODUCT_CODES),
        "amount":         round(random.uniform(10.0, 500.0), 2),
        "tx_type":        random.choice(TX_TYPES),
        "event_ts":       datetime.now(timezone.utc).isoformat(),
    }


def on_delivery(err, msg):
    if err:
        print(f"[ERROR] {err}")
    else:
        print(
            f"[OK]  partition={msg.partition()}  offset={msg.offset()}"
            f"  key={msg.key()}"
        )


def run(n: int = 100, delay_s: float = 0.05) -> None:
    schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

    avro_serializer = AvroSerializer(
        schema_registry_client=schema_registry,
        schema_str=TRANSACTION_SCHEMA_STR,
        to_dict=lambda obj, _ctx: obj,   # dict → dict (no mapping needed)
    )

    producer = SerializingProducer({
        "bootstrap.servers":  BOOTSTRAP,
        "key.serializer":     StringSerializer("utf_8"),
        "value.serializer":   avro_serializer,
        "acks":               "all",
        "retries":            5,
    })

    print(f"Producing {n} Avro events to '{TOPIC}'...\n")

    for i in range(n):
        event = make_event()
        producer.produce(
            topic=TOPIC,
            key=event["company_id"],
            value=event,               # SerializingProducer calls avro_serializer here
            on_delivery=on_delivery,
        )
        if i % 10 == 0:
            producer.poll(0)
        time.sleep(delay_s)

    producer.flush()
    print(f"\n[DONE] {n} Avro events produced")
    print(f"       Schema visible at: http://localhost:8081/subjects/{TOPIC}-value/versions")


if __name__ == "__main__":
    run()
