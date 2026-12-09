"""E-commerce clickstream simulator: realistic but deliberately dirty events for the lab."""
import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

CATALOG = {
    "electronics": [("sku-101", 349.0), ("sku-102", 1299.0), ("sku-103", 89.0), ("sku-104", 1999.0)],
    "fashion": [("sku-201", 59.0), ("sku-202", 120.0), ("sku-203", 35.0)],
    "home": [("sku-301", 210.0), ("sku-302", 45.0), ("sku-303", 599.0)],
    "sports": [("sku-401", 80.0), ("sku-402", 150.0)],
    "books": [("sku-501", 15.0), ("sku-502", 24.0)],
}
COUNTRIES = ["FR", "FR", "FR", "DE", "ES", "IT", "BE", "GB"]
N_USERS = 500

DUPLICATE_RATE = float(os.getenv("DUPLICATE_RATE", "0.03"))
LATE_RATE = float(os.getenv("LATE_RATE", "0.03"))
LATE_MIN_SEC = int(os.getenv("LATE_MIN_SEC", "60"))
LATE_MAX_SEC = int(os.getenv("LATE_MAX_SEC", "240"))
BAD_EVERY = int(os.getenv("BAD_EVERY", "100"))  # one malformed payload every N events (deterministic)
FRAUD_EVERY_SEC = 45


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def make_event(user_id, event_type, now, event_time=None):
    category = random.choice(list(CATALOG))
    sku, price = random.choice(CATALOG[category])
    event = {
        "event_id": str(uuid.uuid4()),
        "event_time": iso(event_time or now),
        "user_id": user_id,
        "session_id": f"s-{user_id}-{now.strftime('%H%M')}",
        "event_type": event_type,
        "product_id": sku,
        "category": category,
        "country": random.choice(COUNTRIES),
    }
    if event_type == "purchase":
        event["amount"] = round(price * random.choice([1, 1, 1, 2]), 2)
    return event


def normal_events(now):
    user_id = f"u{random.randint(1, N_USERS)}"
    event_type = random.choices(["view", "add_to_cart", "purchase"], weights=[70, 20, 10])[0]
    event_time = None
    if random.random() < LATE_RATE:
        event_time = now - timedelta(seconds=random.randint(LATE_MIN_SEC, LATE_MAX_SEC))
    return [make_event(user_id, event_type, now, event_time)]


def fraud_burst(now):
    """One user pays 5 times in a few seconds."""
    user_id = f"u{random.randint(1, N_USERS)}"
    events = [make_event(user_id, "purchase", now) for _ in range(5)]
    for e in events:
        e["amount"] = round(random.uniform(900, 2500), 2)
    return events


_event_count = 0


def to_messages(events):
    """Yield (key, value) pairs; adds duplicates and a malformed payload every BAD_EVERY events."""
    global _event_count
    for e in events:
        _event_count += 1
        yield e["user_id"], json.dumps(e)
        if random.random() < DUPLICATE_RATE:
            yield e["user_id"], json.dumps(e)
        if _event_count % BAD_EVERY == 0:
            yield e["user_id"], '{"event_id": "broken", "event_time": '


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=float(os.getenv("EVENTS_PER_SEC", "20")))
    parser.add_argument("--topic", default=os.getenv("TOPIC", "clicks"))
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    parser.add_argument("--seconds", type=float, default=0, help="stop after N seconds (0 = forever)")
    parser.add_argument("--dry-run", action="store_true", help="print to stdout instead of Kafka")
    args = parser.parse_args()

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})

    start = time.time()
    next_fraud = start + FRAUD_EVERY_SEC
    sent = 0
    print(f"producing to {args.topic} at ~{args.rate}/s (dry-run={args.dry_run})", file=sys.stderr)
    try:
        while args.seconds == 0 or time.time() - start < args.seconds:
            tick = time.time()
            now = datetime.now(timezone.utc)
            events = normal_events(now)
            if tick >= next_fraud:
                events += fraud_burst(now)
                next_fraud = tick + FRAUD_EVERY_SEC
            for key, value in to_messages(events):
                if producer:
                    producer.produce(args.topic, key=key, value=value)
                    producer.poll(0)
                else:
                    print(value)
                sent += 1
            time.sleep(max(0.0, 1.0 / args.rate - (time.time() - tick)))
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush(10)
        print(f"sent {sent} messages", file=sys.stderr)


if __name__ == "__main__":
    main()
