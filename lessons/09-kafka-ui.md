# Lesson 9: Kafka UI

## What is it?

Kafka UI is an open-source web interface for managing and monitoring Apache Kafka clusters. It provides a user-friendly way to browse topics, view messages, manage consumer groups, and inspect cluster health — all without touching the command line.

Developed by Provectus, it's become one of the most popular Kafka management tools due to its clean interface and comprehensive feature set.

## Why do we use it?

Kafka UI makes Kafka operations accessible and visual:

- **Visual Topic Management**: Browse topics, partitions, and messages without CLI commands
- **Message Inspection**: View, search, and filter messages in real-time
- **Consumer Group Monitoring**: Track consumer lag and partition assignments
- **Schema Registry Integration**: View and manage Avro/JSON schemas
- **Cluster Overview**: Monitor broker health, partition distribution, and throughput

## Key Concepts

### Clusters
Kafka UI can connect to multiple Kafka clusters. Each cluster connection includes:
- Bootstrap servers
- Schema Registry URL (optional)
- Connect clusters (optional)

### Topics View
The topics view shows:
- Topic names and partition counts
- Message count and size
- Replication factor
- Retention settings

### Messages View
For each topic, you can:
- Browse messages by partition and offset
- Filter by key, value, or timestamp
- View message headers
- See deserialized Avro/JSON content (with Schema Registry)

### Consumer Groups
Monitor consumer applications:
- Group ID and state
- Member assignments
- Partition lag (how far behind the consumer is)
- Offset positions

### Brokers
View cluster infrastructure:
- Broker IDs and addresses
- Partition leadership
- Under-replicated partitions

## In This Project

Our Kafka UI setup (`docker-compose.yml`):

```yaml
kafka-ui:
  image: provectuslabs/kafka-ui:latest
  ports:
    - "8080:8080"
  depends_on:
    - kafka
    - schema-registry
  environment:
    DYNAMIC_CONFIG_ENABLED: "true"
    KAFKA_CLUSTERS_0_NAME: "local"
    KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: "kafka:29092"
    KAFKA_CLUSTERS_0_SCHEMAREGISTRY: "http://schema-registry:8082"
```

**Configuration:**
- **Cluster Name**: `local`
- **Bootstrap Servers**: `kafka:29092` (internal Docker network)
- **Schema Registry**: `http://schema-registry:8082`
- **Dynamic Config**: Allows runtime configuration changes

## Explore It

### Access Kafka UI
Open [http://localhost:8080](http://localhost:8080) — no login required.

### Browse Topics

1. Click **Topics** in the left sidebar
2. You'll see `orders.raw` and `orders.enriched`
3. Click a topic name to see details:
   - **Overview**: Partition count, replication, retention
   - **Messages**: Browse actual message content
   - **Consumers**: Which groups are reading this topic
   - **Settings**: Topic configuration

### View Messages

1. Go to **Topics** → `orders.raw` → **Messages**
2. Messages appear in real-time as they arrive
3. Click a message to see:
   - Key and value (JSON formatted)
   - Headers
   - Partition and offset
   - Timestamp

**Filters:**
- **Partition**: View specific partition only
- **Offset**: Start from a specific offset
- **Timestamp**: Filter by time range
- **Search**: Filter by key or value content

### Monitor Consumer Groups

1. Click **Consumer Groups** in the sidebar
2. Find `orders-job` (the Flink consumer)
3. View:
   - **Members**: Active consumer instances
   - **Topics**: Which topics this group reads
   - **Lag**: Messages waiting to be processed

**Understanding Lag:**
```
Lag = Latest Offset - Consumer Offset

High lag = Consumer is falling behind
Zero lag = Consumer is caught up
```

### Inspect Schema Registry

1. Click **Schema Registry** in the sidebar
2. Browse registered schemas:
   - `orders.raw-value`
   - `orders.enriched-value`
3. Click a schema to see:
   - Schema definition (Avro JSON)
   - Version history
   - Compatibility settings

### Create a Topic (Manual)

1. Click **Topics** → **Add a Topic**
2. Configure:
   - Name: `test-topic`
   - Partitions: `3`
   - Replication Factor: `1`
3. Click **Create Topic**

### Produce a Test Message

1. Go to **Topics** → `orders.raw` → **Messages**
2. Click **Produce Message**
3. Enter:
   - Key: `test-order-123`
   - Value: `{"order_id": "test-123", "customer_id": "cust-1", "status": "CREATED", "currency": "EUR", "amount": 99.99, "event_time": 1700000000000}`
4. Click **Produce Message**

### Reset Consumer Offsets

1. Go to **Consumer Groups** → `orders-job`
2. Click **Reset Offsets**
3. Choose:
   - **Earliest**: Reprocess all messages
   - **Latest**: Skip to end
   - **Specific offset**: Choose exact position

⚠️ **Warning**: Stop the consumer before resetting offsets!

## Common Tasks

### Find a Specific Message
1. Topics → Select topic → Messages
2. Use the search/filter box
3. Filter by key, value content, or time range

### Check Why Consumer is Lagging
1. Consumer Groups → Select group
2. Look at **Lag** column per partition
3. Check if specific partitions have high lag (possible hot partition)

### Debug Message Format Issues
1. Topics → Select topic → Messages
2. View raw message value
3. Compare against Schema Registry schema

## Learn More

- [Kafka UI GitHub](https://github.com/provectus/kafka-ui)
- [Kafka UI Documentation](https://docs.kafka-ui.provectus.io/)
- [Configuration Options](https://docs.kafka-ui.provectus.io/configuration/configuration-file)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)

---

**Previous:** [Lesson 8 - Grafana](08-grafana.md) | **Next:** [Lesson 10 - Python Producer](10-python-producer.md)

