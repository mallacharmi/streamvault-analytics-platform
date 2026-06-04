"""
ingestion/producers/events_producer.py
Produces synthetic user behavioural events to sv.user_events.raw Kafka topic.
"""

import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from faker import Faker

fake = Faker()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "sv.user_events.raw"

EVENT_TYPES = [
    "page_view",
    "product_view",
    "add_to_cart",
    "remove_from_cart",
    "checkout_start",
    "purchase",
    "search",
]

DEVICE_TYPES = ["mobile", "desktop", "tablet"]
REGIONS = ["north", "south", "east", "west"]
PRODUCTS = [f"PROD-{i:05d}" for i in range(1, 501)]
CATEGORIES = ["Electronics", "Clothing", "Home", "Books", "Sports", "Beauty", "Food"]


def delivery_report(err, msg):
    """Callback for Kafka message delivery confirmation."""
    if err is not None:
        print(f"[ERROR] Delivery failed for message {msg.key()}: {err}", file=sys.stderr)


def _make_properties(event_type: str) -> dict:
    """Generate event-type-specific properties."""
    if event_type == "page_view":
        return {
            "referrer": fake.url(),
            "load_time_ms": random.randint(100, 5000),
        }
    elif event_type == "product_view":
        return {
            "product_name": fake.word().capitalize() + " " + fake.word().capitalize(),
            "category": random.choice(CATEGORIES),
            "price": round(random.uniform(5.0, 999.99), 2),
        }
    elif event_type == "search":
        return {
            "query": fake.words(nb=random.randint(1, 4), unique=True),
            "results_count": random.randint(0, 200),
        }
    else:
        # add_to_cart, remove_from_cart, checkout_start, purchase
        return {
            "cart_value": round(random.uniform(10.0, 5000.0), 2),
        }


def generate_session_events(session_id: str, user_id: str, num_events: int) -> list:
    """
    Returns a list of event dicts for a single user session.
    Events must be ordered by event_timestamp ascending.
    Each dict must contain all fields matching raw.user_events.
    Ensures logical coherence: purchase only follows add_to_cart.
    """
    events = []
    device_type = random.choice(DEVICE_TYPES)
    ip_address = fake.ipv4()
    product_id = random.choice(PRODUCTS)

    # Build a coherent sequence of events
    # Always start with page_view or search, then possibly purchase flow
    base_sequence = _build_coherent_sequence(num_events)

    base_time = datetime.now(timezone.utc) - timedelta(minutes=random.randint(5, 120))

    for i, event_type in enumerate(base_sequence):
        event_id = f"EVT-{uuid.uuid4().hex[:16].upper()}"
        event_timestamp = base_time + timedelta(seconds=i * random.randint(5, 60))

        # Some events have a product_id, some don't
        evt_product_id = None
        if event_type in ("product_view", "add_to_cart", "remove_from_cart", "purchase"):
            evt_product_id = product_id

        page_url = None
        if event_type in ("page_view", "product_view", "search"):
            page_url = fake.url() + "/" + fake.slug()

        event = {
            "event_id": event_id,
            "user_id": user_id,
            "event_type": event_type,
            "product_id": evt_product_id,
            "session_id": session_id,
            "page_url": page_url,
            "device_type": device_type,
            "ip_address": ip_address,
            "event_timestamp": event_timestamp.isoformat(),
            "properties": _make_properties(event_type),
        }
        events.append(event)

    # Events must be ordered by event_timestamp ascending (already are, but sort to be safe)
    events.sort(key=lambda e: e["event_timestamp"])
    return events


def _build_coherent_sequence(num_events: int) -> list:
    """
    Builds a logically coherent event sequence.
    Guarantees that 'purchase' is only included after 'add_to_cart'.
    """
    if num_events <= 0:
        return []

    sequence = []
    has_add_to_cart = False
    has_checkout = False

    # Start with entry events
    entry = random.choice(["page_view", "search"])
    sequence.append(entry)

    for _ in range(num_events - 1):
        if len(sequence) >= num_events:
            break

        last = sequence[-1]

        # Build a realistic next event
        if last in ("page_view", "search"):
            next_event = random.choice(["product_view", "page_view", "search"])
        elif last == "product_view":
            next_event = random.choice([
                "add_to_cart", "product_view", "page_view", "search", "remove_from_cart"
            ])
        elif last == "add_to_cart":
            has_add_to_cart = True
            next_event = random.choice([
                "checkout_start", "add_to_cart", "remove_from_cart", "product_view"
            ])
        elif last == "remove_from_cart":
            next_event = random.choice(["product_view", "page_view", "add_to_cart"])
        elif last == "checkout_start":
            has_checkout = True
            next_event = "purchase" if has_add_to_cart else "page_view"
        elif last == "purchase":
            next_event = random.choice(["page_view", "product_view"])
        else:
            next_event = random.choice(EVENT_TYPES)

        sequence.append(next_event)

    # Trim to num_events
    return sequence[:num_events]


def run_producer(
    rate: int = 5,
    duration: int = 60,
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
) -> None:
    """Runs the events producer loop."""
    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "retries": 3,
    }
    producer = Producer(producer_conf)
    interval = 1.0 / rate
    end_time = time.time() + duration
    count = 0

    print(f"[INFO] Starting events producer: rate={rate}/s, duration={duration}s")

    while time.time() < end_time:
        loop_start = time.time()
        session_id = f"SES-{uuid.uuid4().hex[:16].upper()}"
        user_id = f"USR-{fake.bothify(text='????####').upper()}"
        num_events = random.randint(2, 8)

        session_events = generate_session_events(session_id, user_id, num_events)

        for event in session_events:
            payload = json.dumps(event).encode("utf-8")
            key = event["session_id"].encode("utf-8")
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
    print(f"[INFO] Events producer finished. Total messages produced: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="StreamVault Events Producer")
    parser.add_argument("--rate", type=int, default=5, help="Sessions per second")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds")
    args = parser.parse_args()
    run_producer(rate=args.rate, duration=args.duration)
