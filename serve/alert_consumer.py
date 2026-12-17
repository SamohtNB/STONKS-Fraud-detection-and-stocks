"""Idempotent Kafka alert consumer using Redis SET NX."""

import json

import redis
from confluent_kafka import Consumer


REDIS = redis.Redis(host="redis", port=6379, decode_responses=True)
consumer = Consumer(
    {
        "bootstrap.servers": "kafka:9092",
        "group.id": "fraud-risk-team",
        "enable.auto.commit": True,
        "auto.offset.reset": "earliest",
    }
)
consumer.subscribe(["alerts"])

print("Fraud alert consumer listening")
try:
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(f"Kafka error: {message.error()}")
            continue

        alert = json.loads(message.value())
        key = f"alert:{alert['window_start']}:{alert['user_id']}"
        if REDIS.set(key, "1", nx=True, ex=3600):
            print(
                "FRAUD ALERT:",
                alert["user_id"],
                alert["purchases"],
                "purchases",
                alert["amount_sum"],
                "EUR",
                "score",
                alert["fraud_score"],
                flush=True,
            )
        else:
            print(f"Duplicate alert skipped: {alert['user_id']}", flush=True)
finally:
    consumer.close()
