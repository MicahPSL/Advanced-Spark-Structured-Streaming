
from kafka import KafkaProducer
from pathlib import Path
import time

TOPIC = "events"
BOOTSTRAP_SERVERS = "localhost:9092"

DATA_FILE = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "events_dirty.json"
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    acks="all"
)

count = 0

try:
    with open(DATA_FILE, "rb") as file:
        for line in file:
            payload = line.rstrip(b"\r\n")

            producer.send(TOPIC, value=payload).get(timeout=10)

            count += 1
            print(f"Event {count}: {payload.decode('utf-8')}")

            time.sleep(0.05)

    producer.flush()
    print(f"\nTotal events sent: {count}")

finally:
    producer.close()
