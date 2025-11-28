# Track 1 – Lesson 9: Python Kafka Producer

## What is it?

The Python producer is a simple application that generates fake order events and publishes them to Kafka. It simulates a real-world order service, creating realistic test data for the streaming pipeline.

Built with `confluent-kafka` (the official Confluent Python client), it demonstrates how applications integrate with Kafka as event sources.

## Why do we use it?

Every streaming pipeline needs data. The producer provides:

- **Realistic Test Data**: Generates orders with varied customers, amounts, currencies, and statuses
- **Continuous Flow**: Produces events at regular intervals for testing real-time processing
- **Schema Compliance**: Events match the `OrderRaw` Avro schema for downstream validation
- **Learning Tool**: Simple codebase to understand Kafka producer patterns

## Key Concepts

### Kafka Producers
A **producer** is a client that publishes records to Kafka topics. Key responsibilities:
- Serialize data (JSON, Avro, Protobuf)
- Determine target partition (by key or round-robin)
- Handle delivery confirmations and retries

### Confluent Kafka Python Client
The `confluent-kafka` library wraps `librdkafka` (high-performance C library):

```python
from confluent_kafka import Producer

producer = Producer({
    'bootstrap.servers': 'kafka:29092',
    'client.id': 'my-producer'
})

producer.produce(
    topic='orders.raw',
    key='order-123',
    value='{"order_id": "123", ...}'
)
producer.flush()  # Wait for delivery
```

### Message Keys
The **key** determines which partition receives the message:
- Same key → Same partition → Ordering guaranteed
- No key → Round-robin across partitions

In this lab, we use `order_id` as the key:
```python
producer.produce(
    topic=topic,
    key=order["order_id"],  # Messages with same order_id go to same partition
    value=payload
)
```

### Delivery Callbacks
Asynchronous confirmation when Kafka acknowledges the message:

```python
def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")

producer.produce(topic, value=data, callback=delivery_report)
producer.poll(0)  # Trigger callbacks
```

### Idempotence & Exactly-Once
Production producers often enable:
- **Idempotence**: Prevents duplicates during retries
- **Transactions**: Atomic writes across topics

```python
Producer({
    'bootstrap.servers': 'kafka:29092',
    'enable.idempotence': True,
    'transactional.id': 'my-tx-producer'
})
```

## In This Project

### Docker Setup

```yaml
orders-producer:
  build: ./python-producer
  depends_on:
    kafka:
      condition: service_healthy
  environment:
    KAFKA_BOOTSTRAP_SERVERS: "kafka:29092"
    ORDERS_TOPIC: "orders.raw"
```

### The Producer Code

**`python-producer/producer.py`:**

```python
from confluent_kafka import Producer
import json
import random
import uuid
import time

def _create_order():
    """Generate a random order matching OrderRaw schema."""
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"cust-{random.randint(1, 50)}",
        "status": random.choice(["CREATED", "PAID", "SHIPPED", "CANCELLED"]),
        "currency": random.choice(["EUR", "USD"]),
        "amount": round(random.uniform(5.0, 500.0), 2),
        "event_time": int(time.time() * 1000)  # Milliseconds
    }

def main():
    producer = Producer({
        'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092'),
        'client.id': 'python-orders-producer'
    })
    
    while True:
        order = _create_order()
        producer.produce(
            topic='orders.raw',
            key=order["order_id"],
            value=json.dumps(order),
            callback=delivery_report
        )
        producer.poll(0)
        time.sleep(5)  # One order every 5 seconds
```

### Generated Event Schema

Each order matches `schemas/order_raw.avsc`:

```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "customer_id": "cust-42",
  "status": "CREATED",
  "currency": "USD",
  "amount": 123.45,
  "event_time": 1700000000000
}
```

**Field Details:**

| Field | Type | Description |
|-------|------|-------------|
| `order_id` | UUID string | Unique order identifier |
| `customer_id` | string | Customer ID (cust-1 to cust-50) |
| `status` | string | CREATED, PAID, SHIPPED, or CANCELLED |
| `currency` | string | EUR or USD |
| `amount` | double | Order amount (5.00 to 500.00) |
| `event_time` | long | Unix timestamp in milliseconds |

## Explore It

> **Note:** The producer starts automatically with `docker compose up -d`. The commands below are for manual control.

### Start/Restart the Producer

```bash
docker compose up -d orders-producer
```

### View Logs

```bash
docker logs -f streamlab-orders-producer
```

Output:
```
Starting orders producer to topic 'orders.raw' on 'kafka:29092'
Sent order: {"order_id": "abc123", "customer_id": "cust-7", ...}
Produced to orders.raw [partition 2] at offset 42
```

### Stop the Producer

```bash
docker compose stop orders-producer
```

### Run Locally (Development)

```bash
cd python-producer
pip install -r requirements.txt

# Point to local Kafka
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
python producer.py
```

### Modify Event Rate

Edit `producer.py` to change the interval:
```python
time.sleep(1)  # One order per second (faster)
time.sleep(30) # One order every 30 seconds (slower)
```

### Test with Custom Event

Produce a single test event:
```bash
docker exec streamlab-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic orders.raw << EOF
{"order_id": "test-001", "customer_id": "cust-99", "status": "CREATED", "currency": "EUR", "amount": 999.99, "event_time": 1700000000000}
EOF
```

### Watch Events in Kafka UI

1. Open [http://localhost:8080](http://localhost:8080)
2. Go to **Topics** → `orders.raw` → **Messages**
3. Watch new orders appear every 5 seconds

## Common Producer Patterns

### Batch for Throughput
```python
# Produce many messages, flush periodically
for i in range(1000):
    producer.produce(topic, value=data)
    if i % 100 == 0:
        producer.poll(0)
producer.flush()
```

### Graceful Shutdown
```python
try:
    while True:
        produce_order()
except KeyboardInterrupt:
    print("Shutting down...")
finally:
    remaining = producer.flush(timeout=10)
    if remaining > 0:
        print(f"Warning: {remaining} messages not delivered")
```

### Error Handling
```python
try:
    producer.produce(topic, value=data)
except BufferError:
    print("Queue full, waiting...")
    producer.poll(1)  # Block until space available
    producer.produce(topic, value=data)
```

## Learn More

- [Confluent Kafka Python Documentation](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [librdkafka Configuration](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
- [Kafka Producer Best Practices](https://docs.confluent.io/platform/current/clients/producer.html)
- [Exactly-Once Semantics](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)

---

[← DynamoDB](1-08-dynamodb.md) | [Index](../README.md) | [Putting It Together →](1-10-putting-it-together.md)

