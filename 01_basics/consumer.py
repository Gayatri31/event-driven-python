"""
01 - Basics: Kafka Consumer
----------------------------
Reads messages from a Kafka topic and prints them.
Run producer.py in one terminal, and this script in another.
"""

import os
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "learn-events")
GROUP_ID = "basics-consumer-group"


def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        # Start from the earliest unread offset for this consumer group.
        # Change to "latest" to only receive messages sent after this run.
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        # Decode bytes back to string
        value_deserializer=lambda v: v.decode("utf-8"),
    )


def main():
    consumer = create_consumer()
    print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Listening on topic: '{TOPIC}' (group: '{GROUP_ID}') — press Ctrl+C to stop\n")

    try:
        for message in consumer:
            print(
                f"Received: '{message.value}' "
                f"| partition={message.partition}, "
                f"offset={message.offset}, "
                f"timestamp={message.timestamp}"
            )
    except KeyboardInterrupt:
        print("\nStopping consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
