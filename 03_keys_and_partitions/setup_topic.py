"""
03 - Keys & Partitions: Topic Setup
=====================================
Run this ONCE before the producer and consumer to create the topic
with 3 partitions. You only need to do this once per Docker session.

WHY DO WE NEED A SETUP SCRIPT?
--------------------------------
In modules 01 and 02, Kafka auto-created topics with 1 partition.
That's fine for learning, but here we need 3 partitions to actually
SEE how Kafka distributes messages — so we create the topic ourselves.

WHAT IS A PARTITION? (ELI5)
-----------------------------
Imagine Kafka is a giant post office.

  A TOPIC is like a category of mail, e.g. "Order Letters".

  But one postal worker handling ALL the order letters would be slow.
  So the post office splits the work into 3 piles (partitions):
    - Pile 0: orders whose address starts with A–H
    - Pile 1: orders whose address starts with I–P
    - Pile 2: orders whose address starts with Q–Z

  Each pile is handled independently and in order.
  That's exactly what Kafka partitions do — split work into ordered lanes.

HOW MANY PARTITIONS SHOULD YOU USE?
-------------------------------------
  - More partitions = more parallelism = faster processing
  - Rule of thumb: number of partitions >= number of consumer instances
  - For learning: 3 is perfect — small enough to see, big enough to matter
"""

import os

from dotenv import load_dotenv
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_KEYED", "keyed-orders")
NUM_PARTITIONS = 3        # We want to see distribution across 3 lanes
REPLICATION_FACTOR = 1   # 1 = fine for local dev (no redundancy needed)


def main():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)

    topic = NewTopic(
        name=TOPIC,
        num_partitions=NUM_PARTITIONS,
        replication_factor=REPLICATION_FACTOR,
    )

    try:
        admin.create_topics([topic])
        print(f"Topic '{TOPIC}' created with {NUM_PARTITIONS} partitions.")
        print()
        print("Think of it as opening 3 checkout lanes at a supermarket.")
        print("Messages will now be spread across lanes 0, 1, and 2.")
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC}' already exists — nothing to do.")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
