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
| `02_...` | *(coming soon)* |

---

## Configuration

Environment variables are loaded from `.env`:

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `learn-events` | Topic used in examples |
