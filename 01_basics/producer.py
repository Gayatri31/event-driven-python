"""
01 - Basics: Kafka Producer
----------------------------
Sends simple string messages to a Kafka topic.
Run this in one terminal, and consumer.py in another.
"""

import os
import time
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "learn-events")


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        # Encode string values to bytes before sending
        value_serializer=lambda v: v.encode("utf-8"),
    )


def main():
    producer = create_producer()
    print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Publishing to topic: '{TOPIC}' — press Ctrl+C to stop\n")

    count = 1
    try:
        while True:
            message = f"Hello from producer — message #{count}"
            future = producer.send(TOPIC, value=message)
            record_metadata = future.get(timeout=10)  # block until sent

            print(
                f"Sent: '{message}' "
                f"-> partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}"
            )

            count += 1
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
