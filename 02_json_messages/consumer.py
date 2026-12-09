"""
02 - JSON Messages: Kafka Consumer
------------------------------------
Deserializes incoming JSON bytes back into Python dicts and
accesses individual fields — just like a real service would.

New concepts vs 01_basics:
- value_deserializer uses json.loads() to convert bytes → dict
- Access structured fields: event_id, event_type, payload, timestamp
- Pretty-print the full event with json.dumps(indent=2)
"""

import json
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_JSON", "json-events")
GROUP_ID = "json-consumer-group"


def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        # Deserialize bytes → JSON string → Python dict
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


def handle_event(event: dict) -> None:
    """
    Process a single event. In a real service this is where you'd
    call a database, trigger another action, etc.
    """
    event_type = event.get("event_type", "unknown")
    event_id = event.get("event_id", "?")
    timestamp = event.get("timestamp", "?")

    print(f"\n--- {event_type} ---")
    print(f"  id        : {event_id}")
    print(f"  timestamp : {timestamp}")
    print(f"  payload   : {json.dumps(event.get('payload', {}), indent=14).strip()}")


def main():
    consumer = create_consumer()
    print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Listening on topic: '{TOPIC}' (group: '{GROUP_ID}') — press Ctrl+C to stop")

    try:
        for message in consumer:
            event: dict = message.value  # already deserialized to dict
            handle_event(event)
    except KeyboardInterrupt:
        print("\nStopping consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
