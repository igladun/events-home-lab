# Lesson 2: Confluent Schema Registry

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

[← Kafka](01-kafka.md) | [Index](../README.md) | [Flink →](03-flink.md)

