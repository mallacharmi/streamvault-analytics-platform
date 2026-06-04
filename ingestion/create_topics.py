"""
ingestion/create_topics.py
Programmatically creates all required Kafka topics for the StreamVault platform.
Run locally: KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python ingestion/create_topics.py
Run in Docker: KAFKA_BOOTSTRAP_SERVERS=kafka:29092 python ingestion/create_topics.py
"""

import os
import sys
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

# Locally use localhost:9092; inside Docker use kafka:29092
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPICS_CONFIG = [
    {
        "name": "sv.orders.raw",
        "num_partitions": 6,
        "replication_factor": 1,
        "config": {"retention.ms": "604800000"},   # 7 days
    },
    {
        "name": "sv.user_events.raw",
        "num_partitions": 12,
        "replication_factor": 1,
        "config": {"retention.ms": "259200000"},   # 3 days
    },
    {
        "name": "sv.inventory.raw",
        "num_partitions": 3,
        "replication_factor": 1,
        "config": {"retention.ms": "604800000"},   # 7 days
    },
    {
        "name": "sv.fraud.alerts",
        "num_partitions": 3,
        "replication_factor": 1,
        "config": {"retention.ms": "2592000000"},  # 30 days
    },
]


def create_topics(bootstrap_servers: str = BOOTSTRAP_SERVERS) -> None:
    """
    Creates all required Kafka topics with their configurations.
    Prints confirmation for each topic or raises a descriptive error.
    """
    print(f"Connecting to Kafka at: {bootstrap_servers}")
    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})

    # Check existing topics
    existing_topics = set()
    try:
        metadata = admin_client.list_topics(timeout=10)
        existing_topics = set(metadata.topics.keys())
    except KafkaException as e:
        raise RuntimeError(f"Failed to connect to Kafka at {bootstrap_servers}: {e}")

    new_topics = []
    for topic_cfg in TOPICS_CONFIG:
        if topic_cfg["name"] in existing_topics:
            print(f"[INFO] Topic already exists, skipping: {topic_cfg['name']}")
            continue
        new_topics.append(
            NewTopic(
                topic=topic_cfg["name"],
                num_partitions=topic_cfg["num_partitions"],
                replication_factor=topic_cfg["replication_factor"],
                config=topic_cfg["config"],
            )
        )

    if not new_topics:
        print("[INFO] All topics already exist.")
        return

    futures = admin_client.create_topics(new_topics)

    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"[SUCCESS] Created topic: {topic_name}")
        except KafkaException as e:
            error_msg = f"Failed to create topic '{topic_name}': {e}"
            print(f"[ERROR] {error_msg}", file=sys.stderr)
            raise RuntimeError(error_msg)


if __name__ == "__main__":
    create_topics()
    print("All topics created successfully.")
