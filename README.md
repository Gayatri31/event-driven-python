# Learn Event-Driven with Python + Kafka

A step-by-step learning project. Each numbered module introduces new concepts, building on the previous one.

## Stack

| Tool | Version |
|------|---------|
| Python | 3.11+ |
| kafka-python-ng | 2.2.3 |
| Apache Kafka | 7.6.0 (Confluent image) |
| Docker Compose | v3.8 |

---

## Quick Start

### 1. Start Kafka locally

```bash
docker compose up -d
```

Kafka will be reachable at `localhost:9092`.

### 2. Set up Python environment

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Run the basics example

Open **two terminals** (both with the venv activated):

**Terminal 1 — Consumer (start this first)**
```bash
python 01_basics/consumer.py
```

**Terminal 2 — Producer**
```bash
python 01_basics/producer.py
```

You should see the producer sending messages and the consumer receiving them in real time.

### 4. Stop Kafka

```bash
docker compose down
```

---

## Modules

| Module | Concepts |
|--------|----------|
| `01_basics/` | Producer, Consumer, topics, offsets, consumer groups |
| `02_json_messages/` | JSON serialization, structured event envelopes, typed payloads |
| `03_keys_and_partitions/` | Message keys, partition routing, key hashing, offsets, ordering guarantee |
| `04_...` | *(coming soon)* |

---

## Configuration

Environment variables are loaded from `.env`:

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `learn-events` | Topic used in `01_basics` |
| `KAFKA_TOPIC_JSON` | `json-events` | Topic used in `02_json_messages` |
| `KAFKA_TOPIC_KEYED` | `keyed-orders` | Topic used in `03_keys_and_partitions` |

## Ways to source dynamic Kafka event data:
| Approach | Tool/Library | Best for |
|----------|-------------|----------|
| **Fake data generation** | `Faker` | Learning, testing, demos — realistic names, emails, amounts |
| **Random stdlib** | `random` | Simple numeric/enum variation, no extra deps |
| **REST API polling** | `httpx` / `requests` | Pull from live APIs (weather, stocks, etc.) and stream as events |
| **Database polling (CDC)** | `Debezium` / `psycopg2` | Capture every INSERT/UPDATE from a DB and produce events |
| **File / CSV streaming** | `csv` / `pandas` | Replay historical data row-by-row |
| **Kafka Connect** | Confluent connectors | Enterprise: auto-ingest from DBs, S3, APIs without writing code |
| **Data faker frameworks** | `mimesis`, `factory_boy` | High-performance bulk generation |
