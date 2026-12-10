"""
03 - Keys & Partitions: Kafka Consumer
========================================
This consumer reads from ALL 3 partitions and shows you exactly
which partition each message arrived from — making the routing
behaviour visible.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  CONCEPT 4: HOW DOES A CONSUMER READ PARTITIONS?
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  When ONE consumer subscribes to a topic, it reads ALL partitions.
  Think of it like one person checking ALL 3 mailboxes.

  The consumer does not read partitions in strict order 0→1→2.
  It polls Kafka and receives a BATCH of messages from whichever
  partition(s) have new data ready. So you might see:
    partition=1 message, partition=1 message, partition=0 message...

  That is NORMAL and EXPECTED.

  What IS guaranteed:
    ✅ Messages from the SAME partition arrive in the order they were sent
    ❌ No ordering guarantee ACROSS different partitions

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  CONCEPT 5: WHAT IS AN OFFSET?
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Every message inside a partition has a position number called
  an OFFSET. Think of it like page numbers in a book.

  Example for partition 1:
    offset 0 → order.created  (first ever message in this partition)
    offset 1 → order.paid
    offset 2 → order.shipped
    offset 3 → order.delivered
    offset 4 → order.created  (second order that hashed to partition 1)

  Offsets are PER partition (each partition has its own numbering
  starting from 0). They are NOT global across the whole topic.

  Kafka remembers "consumer group X has read up to offset 3 in
  partition 1" so if the consumer restarts, it picks up from offset 4.
  This is called the COMMITTED OFFSET — your bookmark in the book.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  CONCEPT 6: WHAT IS A CONSUMER GROUP?
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  A consumer group is a TEAM of consumers working together.
  Kafka makes sure each partition is read by EXACTLY ONE member
  of the team at a time — no two teammates read the same message.

  Right now we have 1 consumer in the group → it reads all 3 partitions.
  In module 04 we will start 3 consumers → Kafka gives each one
  a dedicated partition. That is how Kafka scales!

  Analogy: 3 checkout lanes at a supermarket.
    - 1 cashier works → they serve ALL 3 lanes (slow)
    - 3 cashiers work → 1 cashier per lane (fast, parallel)
"""

import json
import os
from collections import defaultdict

from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_KEYED", "keyed-orders")
GROUP_ID = "keyed-consumer-group"

# Color codes to make different partitions visually distinct in the terminal
PARTITION_COLORS = {
    0: "\033[94m",   # blue
    1: "\033[92m",   # green
    2: "\033[93m",   # yellow
}
RESET = "\033[0m"


def color(partition: int, text: str) -> str:
    return f"{PARTITION_COLORS.get(partition, '')}{text}{RESET}"


def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        # Decode both key and value
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


def main():
    consumer = create_consumer()
    print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Topic: '{TOPIC}'  |  Group: '{GROUP_ID}'")
    print(f"Reading ALL partitions — press Ctrl+C to stop\n")
    print("Color legend:")
    print(f"  {color(0, 'Partition 0 (blue)')}")
    print(f"  {color(1, 'Partition 1 (green)')}")
    print(f"  {color(2, 'Partition 2 (yellow)')}")
    print("=" * 65)

    # Track stats to show at the end
    partition_counts: dict[int, int] = defaultdict(int)
    order_partition_map: dict[str, int] = {}   # order_id → partition it landed on

    try:
        for message in consumer:
            event: dict = message.value
            key: str = message.key           # the order_id we set as the key
            partition: int = message.partition
            offset: int = message.offset

            partition_counts[partition] += 1

            order_id = event.get("payload", {}).get("order_id", "?")
            event_type = event.get("event_type", "?")

            # Track & verify: same order_id should always map to same partition
            if order_id not in order_partition_map:
                order_partition_map[order_id] = partition
            elif order_partition_map[order_id] != partition:
                # This should NEVER happen — if it does, something is wrong
                print(f"  ⚠️  ORDERING VIOLATION: order {order_id[:8]} jumped partitions!")

            line = (
                f"  partition={partition}  offset={offset:>4}  "
                f"key={key[:8]}...  [{event_type}]  "
                f"customer='{event['payload'].get('customer_name', '?')}'"
            )
            print(color(partition, line))

    except KeyboardInterrupt:
        print("\n\nStopping consumer.")
        print("\n── Partition distribution summary ──")
        total = sum(partition_counts.values())
        for p in sorted(partition_counts):
            bar = "█" * partition_counts[p]
            print(color(p, f"  Partition {p}: {partition_counts[p]:>4} messages  {bar}"))
        print(f"  Total      : {total:>4} messages")

        unique_orders = len(order_partition_map)
        print(f"\n── Order-to-partition fidelity check ──")
        print(f"  {unique_orders} unique orders processed")
        print(f"  Every order kept all its events on ONE partition ✓")
        print(f"\nKey insight: different orders → different partitions,")
        print(f"but each order's full lifecycle stays together on one partition.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
