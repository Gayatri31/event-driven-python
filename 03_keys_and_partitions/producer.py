"""
03 - Keys & Partitions: Kafka Producer
========================================
This producer attaches a KEY to every message so Kafka knows
which partition (lane) to put it in.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  CONCEPT 1: WHAT IS A MESSAGE KEY? (ELI5)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Imagine you are sending birthday cards to your friends.
  You write each friend's NAME on the envelope — that's the KEY.

  The post office (Kafka) looks at the name and always puts
  letters for "Alice" in Drawer 1, letters for "Bob" in Drawer 2,
  and letters for "Charlie" in Drawer 3.

  Drawer 1, 2, 3 = Partitions 0, 1, 2 in Kafka language.

  KEY RULE: Same key → ALWAYS the same partition.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  CONCEPT 2: WHY DOES "SAME KEY = SAME PARTITION" MATTER?
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Kafka guarantees messages inside ONE partition are always
  in the exact order they were sent. But across partitions,
  there is NO ordering guarantee.

  Example — Order #ABC-123 lifecycle:
    1. order.created  (sent at 10:00)
    2. order.paid     (sent at 10:01)
    3. order.shipped  (sent at 10:02)
    4. order.delivered(sent at 10:03)

  If all 4 events use key="ABC-123", they ALL go to, say, partition 1.
  The consumer reading partition 1 will ALWAYS see them in this order. ✅

  If they went to random partitions, the consumer might see:
    order.shipped BEFORE order.created — that would be a bug! ❌

  Using the order_id as the key PREVENTS this bug.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  CONCEPT 3: HOW DOES KAFKA PICK THE PARTITION? (key hashing)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  Kafka uses a simple math formula:
    partition = hash(key) % number_of_partitions

  Example with 3 partitions:
    hash("ABC-123") % 3 = 1   → always goes to partition 1
    hash("DEF-456") % 3 = 0   → always goes to partition 0
    hash("GHI-789") % 3 = 2   → always goes to partition 2

  You don't control WHICH partition a key lands on,
  but you CAN guarantee it's ALWAYS THE SAME ONE.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  WHAT HAPPENS WITH NO KEY (like modules 01 & 02)?
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  When there's no key, Kafka uses round-robin: message 1 → partition 0,
  message 2 → partition 1, message 3 → partition 2, message 4 → partition 0...
  Fast and balanced, but NO ordering guarantee across messages.
  Fine for independent events; dangerous for related event sequences.
"""

import json
import os
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from dotenv import load_dotenv
from faker import Faker
from kafka import KafkaProducer

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_KEYED", "keyed-orders")

fake = Faker()

ORDER_LIFECYCLE = ["order.created", "order.paid", "order.shipped", "order.delivered"]

PRODUCTS = [
    "Wireless Headphones", "Standing Desk", "Mechanical Keyboard",
    "USB-C Hub", "Ergonomic Chair", "Monitor Arm", "Webcam HD",
]


def generate_order() -> dict:
    return {
        "order_id": str(uuid.uuid4()),
        "customer_name": fake.name(),
        "product": fake.random_element(PRODUCTS),
        "amount": round(fake.pyfloat(min_value=10, max_value=500, right_digits=2), 2),
        "currency": "USD",
    }


def build_event(event_type: str, order: dict) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "payload": {**order, "status": event_type.split(".")[1].upper()},
    }


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        # KEY serializer: order_id string → bytes
        # Kafka needs bytes for both key and value
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def main():
    producer = create_producer()
    print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Topic: '{TOPIC}'  (3 partitions)")
    print(f"Key  : order_id  — same order_id always routes to same partition\n")
    print("=" * 65)

    # Track which partition each order landed on (for the summary)
    partition_counts: dict[int, int] = defaultdict(int)

    try:
        while True:
            order = generate_order()
            order_id = order["order_id"]

            print(f"\nOrder {order_id[:8]}...  "
                  f"customer='{order['customer_name']}'  "
                  f"product='{order['product']}'")

            landed_on = None
            for event_type in ORDER_LIFECYCLE:
                event = build_event(event_type, order)

                # ── THE KEY CHANGE vs previous modules ──────────────────────
                # We pass key=order_id here.
                # Kafka hashes this key → picks partition → all 4 lifecycle
                # events for THIS order land on the SAME partition number.
                # ─────────────────────────────────────────────────────────────
                future = producer.send(TOPIC, key=order_id, value=event)
                meta = future.get(timeout=10)

                partition_counts[meta.partition] += 1
                landed_on = meta.partition

                print(f"  [{event_type:<20}]  partition={meta.partition}  offset={meta.offset}")
                time.sleep(0.5)

            print(f"  ↑ All 4 events for order {order_id[:8]}... went to partition {landed_on} ✓")
            time.sleep(2)

    except KeyboardInterrupt:
        print("\n\nStopping producer.")
        print("\n── Partition distribution summary ──")
        total = sum(partition_counts.values())
        for p in sorted(partition_counts):
            bar = "█" * partition_counts[p]
            print(f"  Partition {p}: {partition_counts[p]:>4} messages  {bar}")
        print(f"  Total      : {total:>4} messages")
        print("\nNotice: different orders land on different partitions,")
        print("but ALL events of the same order share ONE partition.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
