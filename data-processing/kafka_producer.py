import csv
import json
import time
import os
from pathlib import Path
from kafka import KafkaProducer

# Kafka configuration
bootstrap_server = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"
)

topic = os.getenv("KAFKA_TOPIC", "campus_events")

producer = KafkaProducer(
    bootstrap_servers=bootstrap_server,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

# Dataset path
file_path = (
    Path(__file__).resolve().parent
    / "data"
    / "campus_events.csv"
)

file_path = Path(os.getenv('CAMPUS_DATA', file_path.parent)) / file_path.name
count = 0
delay = float(os.getenv("EVENT_DELAY", "0.1"))
pending = []

print("Starting Kafka Producer...")

try:
    with open(file_path, newline="", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        for event in reader:
            pending.append(producer.send(
                topic,
                key=event["location_id"].encode("utf-8"),
                value=event
            ))
            if delay or len(pending) >= 500:
                for future in pending:
                    future.get(timeout=30)
                pending.clear()

            count += 1
            if delay:
                print(f"Event {count} sent: {event}")

            time.sleep(delay)

    producer.flush()
    for future in pending:
        future.get(timeout=30)
    print("All events sent successfully!")
    print("Total events sent:", count)

finally:
    producer.close()