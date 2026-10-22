"""
Lab 06 — Avro schema for the transactions event, shared across all layers.

Why Avro + Schema Registry?
  JSON has no enforced schema — a producer can add or rename a field and
  silently break every downstream consumer. Avro + Schema Registry enforces
  a contract: a producer CANNOT publish an incompatible schema without
  an explicit approval step (BACKWARD / FORWARD / FULL compatibility modes).

  Schema Registry stores every version of every schema. The producer embeds
  a schema ID (4 bytes) in each Avro message. The consumer fetches that schema
  by ID to deserialize — no schema file needed at the consumer.

  This is how an enterprise event bus works internally: every topic has a registered
  schema and the SDK enforces it on produce.

Compatibility modes (set per subject in Schema Registry):
  BACKWARD   — new schema can read data written with the previous schema
               (safe to add optional fields with defaults)
  FORWARD    — old schema can read data written with the new schema
  FULL       — both directions (most restrictive, safest for shared topics)
  NONE       — no enforcement (what we use in early-dev labs)
"""
import json

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

SCHEMA_REGISTRY_URL = "http://localhost:8081"

TRANSACTION_SCHEMA = {
    "type": "record",
    "name": "Transaction",
    "namespace": "com.example.lab",
    "doc": "A single financial transaction event",
    "fields": [
        {"name": "transaction_id", "type": "string",  "doc": "UUID, business key for dedup"},
        {"name": "company_id",     "type": "string",  "doc": "Partition key — per-company ordering"},
        {"name": "product_code",   "type": "string"},
        {"name": "amount",         "type": "double"},
        {"name": "tx_type",        "type": "string"},
        {"name": "event_ts",       "type": "string",  "doc": "ISO-8601 UTC timestamp"},
    ],
}

TRANSACTION_SCHEMA_STR = json.dumps(TRANSACTION_SCHEMA)
SUBJECT = "transactions.raw-value"


def get_client() -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})


def register() -> int:
    """Register (or return existing) schema ID. Idempotent."""
    client = get_client()
    schema_id = client.register_schema(SUBJECT, Schema(TRANSACTION_SCHEMA_STR, "AVRO"))
    print(f"[SCHEMA] registered '{SUBJECT}'  schema_id={schema_id}")
    return schema_id


def get_latest() -> dict:
    client = get_client()
    registered = client.get_latest_version(SUBJECT)
    return {
        "subject":   registered.subject,
        "version":   registered.version,
        "schema_id": registered.schema_id,
        "schema":    json.loads(registered.schema.schema_str),
    }


if __name__ == "__main__":
    import sys
    info = get_latest() if "--check" in sys.argv else {"schema_id": register()}
    print(json.dumps(info, indent=2))
