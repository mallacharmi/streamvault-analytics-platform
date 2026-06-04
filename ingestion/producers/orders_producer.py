"""
ingestion/producers/orders_producer.py
Produces synthetic order events to the sv.orders.raw Kafka topic.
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
TOPIC = "sv.orders.raw"

ORDER_STATUSES = ["pending", "confirmed", "shipped", "delivered", "cancelled", "returned"]
STATUS_WEIGHTS = [5, 10, 15, 50, 10, 10]  # delivered is most common

REGIONS = ["north", "south", "east", "west"]

PRODUCTS = [f"PROD-{i:05d}" for i in range(1, 501)]


def delivery_report(err, msg):
    """Callback for Kafka message delivery confirmation."""
    if err is not None:
        print(f"[ERROR] Delivery failed for message {msg.key()}: {err}", file=sys.stderr)
    # On success, we silently ignore to reduce noise


def generate_order_event(region: str) -> dict:
    """
    Returns a single order event dict with all required fields.
    The dict must be JSON-serialisable.
    Must include: order_id, user_id, product_id, quantity,
                  unit_price, discount_pct, order_status,
                  region, created_at (ISO format string)
    """
    order_id = f"ORD-{uuid.uuid4().hex[:16].upper()}"
    user_id = f"USR-{fake.bothify(text='????####').upper()}"
    product_id = random.choice(PRODUCTS)
    quantity = random.randint(1, 20)
    unit_price = round(random.uniform(1.00, 9999.99), 2)
    order_status = random.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS, k=1)[0]

    # 70% of orders have 0 discount; 30% get a discount between 5 and 50
    if random.random() < 0.70:
        discount_pct = 0.00
    else:
        discount_pct = round(random.uniform(5, 50), 2)

    created_at = datetime.now(timezone.utc).isoformat()

    return {
        "order_id": order_id,
        "user_id": user_id,
        "product_id": product_id,
        "quantity": quantity,
        "unit_price": unit_price,
        "discount_pct": discount_pct,
        "order_status": order_status,
        "region": region,
        "created_at": created_at,
        "source_topic": TOPIC,
    }


def run_producer(
    rate: int = 10,
    duration: int = 60,
    regions: list = None,
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
) -> None:
    """
    Runs the producer loop for the specified duration at the given rate.
    """
    if regions is None:
        regions = REGIONS

    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "retries": 3,
    }
    producer = Producer(producer_conf)

    interval = 1.0 / rate
    end_time = time.time() + duration
    count = 0

    print(f"[INFO] Starting orders producer: rate={rate}/s, duration={duration}s, regions={regions}")

    while time.time() < end_time:
        loop_start = time.time()
        region = random.choice(regions)
        event = generate_order_event(region)
        payload = json.dumps(event).encode("utf-8")
        key = event["order_id"].encode("utf-8")

        producer.produce(
            topic=TOPIC,
            key=key,
            value=payload,
            callback=delivery_report,
        )
        count += 1
        producer.poll(0)  # Trigger delivery callbacks

        elapsed = time.time() - loop_start
        sleep_time = interval - elapsed
        if sleep_time > 0:
            time.sleep(sleep_time)

    producer.flush()
    print(f"[INFO] Orders producer finished. Total messages produced: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="StreamVault Orders Producer")
    parser.add_argument("--rate", type=int, default=10, help="Events per second")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds")
    parser.add_argument(
        "--region",
        type=str,
        default="north,south,east,west",
        help="Comma-separated list of regions",
    )
    args = parser.parse_args()

    regions_list = [r.strip() for r in args.region.split(",")]
    run_producer(rate=args.rate, duration=args.duration, regions=regions_list)
