# Track 1 – Lesson 3: Confluent Schema Registry

## What is it?

Schema Registry is a centralized service for managing and validating schemas for your Kafka data. It stores versioned schemas (Avro, JSON Schema, or Protobuf) and ensures that producers and consumers agree on the data format.

When a producer sends a message, instead of embedding the full schema with every record, it references a schema ID from the registry. Consumers fetch the schema by ID to deserialize the data.

## Why do we use it?

Schema Registry solves the "schema evolution" problem in event-driven systems:

- **Contract Enforcement**: Producers can't accidentally send malformed data — the registry rejects incompatible schemas.
- **Evolution Safety**: Add new fields without breaking existing consumers through compatibility rules.
- **Efficiency**: Schema IDs are compact (4 bytes) vs. embedding full schemas in every message.
- **Documentation**: The registry serves as a living catalog of your data contracts.

## Key Concepts

### Schema Formats
Schema Registry supports multiple serialization formats:
- **Avro** — Compact binary format with rich schema evolution (most common)
- **JSON Schema** — Human-readable, flexible
- **Protobuf** — Google's efficient binary format

This lab uses **Avro** schemas.

### Subjects
A **subject** is the name under which schemas are registered. By default, subjects follow the pattern `{topic-name}-value` or `{topic-name}-key`.

For example:
- `orders.raw-value` — Schema for the value of messages in `orders.raw`
- `orders.enriched-value` — Schema for enriched order values

### Schema Versions
Each time you register a new schema for a subject, it gets a new **version number**. The registry keeps all versions, allowing consumers to decode old messages.

### Compatibility Modes
Compatibility rules control what schema changes are allowed:

| Mode | Description | Allowed Changes |
|------|-------------|-----------------|
| `BACKWARD` | New schema can read old data | Add optional fields, remove fields |
| `FORWARD` | Old schema can read new data | Remove optional fields, add fields |
| `FULL` | Both directions compatible | Add/remove optional fields only |
| `NONE` | No compatibility checking | Anything goes (dangerous!) |

### Schema ID
Every registered schema gets a globally unique **ID**. Messages include this ID (not the full schema), making serialization efficient.

## How Messages Are Actually Sent

Understanding the message flow helps clarify **who talks to whom** and **when validation happens**.

### The Key Insight: Kafka Doesn't Know About Schemas

**Kafka brokers only see bytes.** They don't parse, validate, or understand your data — they just store and replicate opaque byte arrays. Schema Registry is a **separate service** that clients use independently.

```
┌─────────────┐         HTTP (register/fetch)        ┌──────────────────┐
│   Producer  │ ◄──────────────────────────────────► │  Schema Registry │
│  (your app) │                                      │   (port 8082)    │
└──────┬──────┘                                      └────────┬─────────┘
       │                                                      │
       │  Kafka Protocol (binary messages)                    │ Kafka Protocol
       │                                                      │ (stores schemas
       ▼                                                      │  in _schemas topic)
┌─────────────┐                                               │
│    Kafka    │ ◄─────────────────────────────────────────────┘
│  (port 9092)│
└─────────────┘
```

### Step-by-Step: Producing an Avro Message

When a producer sends a message using the Avro serializer:

**Step 1: Schema Registration (HTTP)**
```
Producer → Schema Registry (HTTP POST /subjects/{subject}/versions)
         ← Returns schema ID (e.g., 1)
```
The serializer checks if the schema is already registered. If not, it registers it and gets back a unique ID. This happens **once per schema**, then the ID is cached.

**Step 2: Serialization (Local)**
The serializer converts your record into bytes:
```
┌───────┬──────────────┬─────────────────────────────┐
│ Magic │  Schema ID   │     Avro Binary Payload     │
│ 0x00  │  (4 bytes)   │    (no schema embedded)     │
└───────┴──────────────┴─────────────────────────────┘
   1 byte    4 bytes         variable length
```

**Step 3: Send to Kafka (Kafka Protocol)**
```
Producer → Kafka (binary message over TCP)
```
Kafka receives these bytes and stores them. **Kafka has no idea what's inside** — it could be Avro, JSON, Protobuf, or random garbage.

### Step-by-Step: Consuming an Avro Message

**Step 1: Fetch from Kafka**
```
Consumer ← Kafka (binary message)
```

**Step 2: Extract Schema ID (Local)**
The deserializer reads the first 5 bytes:
- Byte 0: Magic byte (must be `0x00`)
- Bytes 1-4: Schema ID

**Step 3: Fetch Schema (HTTP)**
```
Consumer → Schema Registry (HTTP GET /schemas/ids/{id})
         ← Returns the Avro schema JSON
```
The schema is cached locally, so this HTTP call only happens once per unique schema ID.

**Step 4: Deserialize (Local)**
Using the fetched schema, the deserializer converts the remaining bytes into a usable object.

## What Happens When Schema Doesn't Match?

Schema validation can fail at **different points** depending on your setup:

### 1. Producer-Side Validation (Serialization Time)

If you use an Avro serializer, validation happens **before** the message reaches Kafka:

```python
# This will FAIL at serialization time — message never reaches Kafka
order = {
    "order_id": "123",
    "customer_id": "cust-1",
    "status": "CREATED",
    "currency": "EUR",
    "amount": "not-a-number",  # ❌ Schema expects double, got string
    "event_time": 1699900000000
}
# SerializationError: "not-a-number" is not a valid double
```

**Result:** `SerializationError` exception. Message is **never sent** to Kafka.

### 2. Schema Compatibility Check (Registration Time)

When you try to register a new schema version that violates compatibility rules:

```bash
# Try to register an incompatible schema (removes required field)
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{\"type\":\"record\",\"name\":\"OrderRaw\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\"}]}"}' \
  http://localhost:8082/subjects/orders.raw-value/versions

# Response (HTTP 409):
# {"error_code":409,"message":"Schema being registered is incompatible with an earlier schema..."}
```

**Result:** HTTP 409 Conflict. The new schema is **rejected** — old consumers won't break.

### 3. Consumer-Side Validation (Deserialization Time)

If a message was produced with a different schema version:

```
Scenario: Producer used schema v2 (has new field "priority")
          Consumer only knows schema v1 (no "priority" field)
```

**With BACKWARD compatibility (default):**
- Consumer can read the message ✅
- Unknown fields are ignored
- Missing optional fields get default values

**With incompatible schemas:**
- Consumer throws `SerializationException`
- Message cannot be processed

### 4. No Validation (JSON without Schema Registry)

If you send plain JSON without using Schema Registry:

```python
# Sending JSON directly — no Schema Registry involved
producer.produce(topic=topic, value=json.dumps(order))
```

**There is NO validation.** You can send anything:
```python
producer.produce(topic=topic, value="garbage data 💥")  # Kafka accepts it!
```

Kafka stores it happily. Consumers will fail when they try to parse it.

> **Note:** This lab's Python producer uses Avro with Schema Registry, so you get proper validation. See the "In This Project" section below for details.

### Comparison Table

| Scenario | When Validation Happens | Who Validates | What Fails |
|----------|------------------------|---------------|------------|
| Avro + Schema Registry | Serialization time | Producer's serializer | `SerializationError` |
| Schema compatibility | Registration time | Schema Registry | HTTP 409 |
| Consumer schema mismatch | Deserialization time | Consumer's deserializer | `SerializationException` |
| Plain JSON (no registry) | Never (or at consumer logic) | Your code | Whatever you wrote |

### Why This Matters

The beauty of Schema Registry is **fail-fast validation**:

1. **Bad data is rejected immediately** — at the producer, before it pollutes your Kafka topics
2. **Breaking changes are blocked** — you can't register incompatible schemas
3. **Consumers are protected** — they know exactly what format to expect

Without Schema Registry, bad data flows through your entire pipeline until something crashes downstream — often hours or days later, and much harder to debug.

## In This Project

Our Schema Registry setup (`docker-compose.yml`):

```yaml
schema-registry:
  image: confluentinc/cp-schema-registry:7.5.0
  ports:
    - "8082:8082"
  environment:
    SCHEMA_REGISTRY_HOST_NAME: schema-registry
    SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: "kafka:29092"
```

**Schemas defined in `schemas/`:**

`order_raw.avsc` — Raw order events:
```json
{
  "type": "record",
  "name": "OrderRaw",
  "namespace": "com.example.streamlab",
  "fields": [
    { "name": "order_id", "type": "string" },
    { "name": "customer_id", "type": "string" },
    { "name": "status", "type": "string" },
    { "name": "currency", "type": "string" },
    { "name": "amount", "type": "double" },
    { "name": "event_time", "type": { "type": "long", "logicalType": "timestamp-millis" } }
  ]
}
```

`order_enriched.avsc` — Enriched orders (adds `amount_eur` and `ingest_time`):
```json
{
  "type": "record",
  "name": "OrderEnriched",
  "namespace": "com.example.streamlab",
  "fields": [
    { "name": "order_id", "type": "string" },
    { "name": "customer_id", "type": "string" },
    { "name": "status", "type": "string" },
    { "name": "currency", "type": "string" },
    { "name": "amount", "type": "double" },
    { "name": "amount_eur", "type": "double" },
    { "name": "event_time", "type": { "type": "long", "logicalType": "timestamp-millis" } },
    { "name": "ingest_time", "type": { "type": "long", "logicalType": "timestamp-millis" } }
  ]
}
```

Schemas are registered by `scripts/register-schemas.sh`.

**Python Producer with Schema Registry (`python-producer/producer.py`):**

The orders producer demonstrates proper Schema Registry integration:

```python
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

# Step 1: Connect to Schema Registry
schema_registry_client = SchemaRegistryClient({"url": "http://schema-registry:8082"})

# Step 2: Create Avro Serializer (registers schema, gets schema ID)
avro_serializer = AvroSerializer(
    schema_registry_client,
    ORDER_RAW_SCHEMA,  # Avro schema as JSON string
    to_dict=_order_to_dict,
)

# Step 3: Serialize and send
value_bytes = avro_serializer(order, serialization_context)  # ← Validation happens HERE
producer.produce(topic=topic, value=value_bytes)
```

Key points:
- The `AvroSerializer` talks to Schema Registry over HTTP to register the schema
- Each message is serialized as `[magic byte] + [4-byte schema ID] + [Avro binary]`
- If data doesn't match the schema, `avro_serializer()` raises an exception **before** sending to Kafka
- Schema ID is cached after the first message, so subsequent calls don't hit the registry

## Explore It

### REST API

Check if Schema Registry is running:
```bash
curl http://localhost:8082/
```

List all subjects:
```bash
curl http://localhost:8082/subjects
```

Get latest schema for a subject:
```bash
curl http://localhost:8082/subjects/orders.raw-value/versions/latest
```

Get all versions of a subject:
```bash
curl http://localhost:8082/subjects/orders.raw-value/versions
```

Get schema by global ID:
```bash
curl http://localhost:8082/schemas/ids/1
```

Check compatibility before registering:
```bash
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{\"type\":\"string\"}"}' \
  http://localhost:8082/compatibility/subjects/orders.raw-value/versions/latest
```

### View in Kafka UI
Open [http://localhost:8080](http://localhost:8080), navigate to "Schema Registry" in the sidebar to browse registered schemas.

## Learn More

- [Confluent Schema Registry Documentation](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Schema Evolution and Compatibility](https://docs.confluent.io/platform/current/schema-registry/avro.html)
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html)
- [Schema Registry REST API Reference](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)

---

[← Kafka](1-02-kafka.md) | [Index](../README.md) | [Kafka UI →](1-04-kafka-ui.md)

