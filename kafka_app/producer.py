import os
import time
import json
import random
import signal
from datetime import datetime, timezone
from faker import Faker
from confluent_kafka import Producer

TOPIC = os.getenv("TOPIC", "people.v1")
BOOTSTRAP = os.getenv("BOOTSTRAP", "localhost:9094")
DELAY_SECS = float(os.getenv("DELAY_SECS", "0.25"))

FOODS = [
    "pizza", "sushi", "tacos", "ramen", "pasta",
    "salad", "steak", "falafel", "paella", "curry",
]

fake = Faker()

conf = {
    "bootstrap.servers": BOOTSTRAP,
    # we're not using auth/security, so PLAINTEXT is fine
    "client.id": "people-producer",
    "linger.ms": 50,
    "retries": 10,
    "acks": "all",
}

producer = Producer(conf)

running = True
def _stop(sig, frame):
    global running
    running = False
    print("\nStopping producer…", flush=True)

signal.signal(signal.SIGINT, _stop)
signal.signal(signal.SIGTERM, _stop)


def delivery_report(err, msg):
    if err is not None:
        # You can comment this out if it's too noisy
        print(f"[DELIVERY ERROR] {err}")
    # else:
    #     print(f"sent -> {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


print(f"Producing to topic={TOPIC}, bootstrap={BOOTSTRAP}. Ctrl+C to stop.")
i = 0
while i < 100:
    evt = {
        "event_id": f"evt_{int(time.time()*1000)}_{i}",
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "fav_food": random.choice(FOODS),
        "event_time": datetime.now(timezone.utc).isoformat(),
    }

    payload = json.dumps(evt, separators=(",", ":"))
    producer.produce(
        TOPIC,
        payload.encode("utf-8"),
        callback=delivery_report,
    )
    print(f"Produced event #{i}: {payload}", flush=True)
    # Serve delivery callbacks
    producer.poll(0)

    i += 1
    time.sleep(DELAY_SECS)


print("Flushing…")
producer.flush()
print("Producer closed.")
