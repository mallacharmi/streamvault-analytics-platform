"""
ingestion/producers/inventory_producer.py
Produces synthetic inventory update events to sv.inventory.raw Kafka topic.
"""

import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from faker import Faker

fake = Faker()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "sv.inventory.raw"

UPDATE_TYPES = ["restock", "sale", "adjustment", "return", "damage_write_off"]

# Positive delta types: restock, return
POSITIVE_DELTA_TYPES = {"restock", "return"}
# Negative delta types: sale, adjustment (negative), damage_write_off
NEGATIVE_DELTA_TYPES = {"sale", "adjustment", "damage_write_off"}

REGIONS = ["NO", "SO", "EA", "WE"]
PRODUCTS = [f"PROD-{i:05d}" for i in range(1, 501)]


def delivery_report(err, msg):
    """Callback for Kafka message delivery confirmation."""
    if err is not None:
        print(f"[ERROR] Delivery failed for message {msg.key()}: {err}", file=sys.stderr)


def _generate_warehouse_id(region_code: str) -> str:
    """Generates a warehouse ID following the pattern WH-{2-letter-region}-{3-digit-number}."""
    number = random.randint(1, 99)
    return f"WH-{region_code}-{number:03d}"


def generate_inventory_event(warehouse_id: str, product_id: str) -> dict:
    """
    Returns a single inventory update dict.
    quantity_delta sign must be consistent with update_type.
    """
    update_type = random.choice(UPDATE_TYPES)
    update_id = f"INV-{uuid.uuid4().hex[:16].upper()}"

    if update_type in POSITIVE_DELTA_TYPES:
        quantity_delta = random.randint(1, 500)
    else:
        # Negative delta for sale, adjustment (negative), damage_write_off
        quantity_delta = -random.randint(1, 100)

    updated_at = datetime.now(timezone.utc).isoformat()

    return {
        "update_id": update_id,
        "product_id": product_id,
        "warehouse_id": warehouse_id,
        "quantity_delta": quantity_delta,
        "update_type": update_type,
        "updated_at": updated_at,
    }


def run_producer(
    rate: int = 5,
    duration: int = 60,
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
) -> None:
    """Runs the inventory producer loop."""
    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "retries": 3,
    }
    producer = Producer(producer_conf)
    interval = 1.0 / rate
    end_time = time.time() + duration
    count = 0

    print(f"[INFO] Starting inventory producer: rate={rate}/s, duration={duration}s")

    while time.time() < end_time:
        loop_start = time.time()

        region_code = random.choice(REGIONS)
        warehouse_id = _generate_warehouse_id(region_code)
        product_id = random.choice(PRODUCTS)

        event = generate_inventory_event(warehouse_id, product_id)
        payload = json.dumps(event).encode("utf-8")
        key = event["product_id"].encode("utf-8")

        producer.produce(
            topic=TOPIC,
            key=key,
            value=payload,
            callback=delivery_report,
        )
        count += 1
        producer.poll(0)

        elapsed = time.time() - loop_start
        sleep_time = interval - elapsed
        if sleep_time > 0:
            time.sleep(sleep_time)

    producer.flush()
    print(f"[INFO] Inventory producer finished. Total messages produced: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="StreamVault Inventory Producer")
    parser.add_argument("--rate", type=int, default=5, help="Events per second")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds")
    args = parser.parse_args()
    run_producer(rate=args.rate, duration=args.duration)
