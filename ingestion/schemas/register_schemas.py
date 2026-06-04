"""
ingestion/schemas/register_schemas.py
Registers Avro schemas for all three raw Kafka topics using Confluent Schema Registry.
Run locally:  SCHEMA_REGISTRY_URL=http://localhost:8081 python ingestion/schemas/register_schemas.py
Run in Docker: SCHEMA_REGISTRY_URL=http://schema-registry:8081 python ingestion/schemas/register_schemas.py
"""

import json
import os
import sys
import requests

# Locally use localhost:8081; inside Docker use http://schema-registry:8081
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")

SCHEMA_FILES = [
    {
        "subject": "sv.orders.raw-value",
        "file": os.path.join(os.path.dirname(__file__), "order_event.avsc"),
    },
    {
        "subject": "sv.user_events.raw-value",
        "file": os.path.join(os.path.dirname(__file__), "user_event.avsc"),
    },
    {
        "subject": "sv.inventory.raw-value",
        "file": os.path.join(os.path.dirname(__file__), "inventory_event.avsc"),
    },
]


def register_schema(subject: str, schema_str: str, registry_url: str = SCHEMA_REGISTRY_URL) -> int:
    """Registers an Avro schema. Returns the schema ID."""
    url = f"{registry_url}/subjects/{subject}/versions"
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    payload = json.dumps({"schema": schema_str, "schemaType": "AVRO"})

    response = requests.post(url, headers=headers, data=payload, timeout=15)

    if response.status_code in (200, 201):
        return response.json()["id"]
    else:
        raise RuntimeError(
            f"Failed to register schema for subject '{subject}'. "
            f"Status: {response.status_code}, Body: {response.text}"
        )


def register_all_schemas(registry_url: str = SCHEMA_REGISTRY_URL) -> None:
    """Reads and registers all Avro schemas."""
    print(f"Connecting to Schema Registry at: {registry_url}")

    for schema_cfg in SCHEMA_FILES:
        subject = schema_cfg["subject"]
        filepath = schema_cfg["file"]

        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Schema file not found: {filepath}")

        with open(filepath, "r") as f:
            schema_str = f.read()

        try:
            schema_id = register_schema(subject, schema_str, registry_url)
            print(f"[SUCCESS] Registered schema '{subject}' with ID: {schema_id}")
        except RuntimeError as e:
            print(f"[ERROR] {e}", file=sys.stderr)
            raise


if __name__ == "__main__":
    register_all_schemas()
    print("All schemas registered successfully.")
