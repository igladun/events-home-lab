# Track 1 – Lesson 2: Apache Kafka

## What is it?

Apache Kafka is a distributed event streaming platform designed for high-throughput, fault-tolerant, real-time data pipelines. Think of it as a highly durable, scalable message bus that lets applications publish and subscribe to streams of records.

Unlike traditional message queues that delete messages after consumption, Kafka retains messages for a configurable period, allowing multiple consumers to read the same data independently.

## Why do we use it?

In streaming architectures, Kafka solves several critical problems:

- **Decoupling**: Producers and consumers don't need to know about each other. The order producer doesn't care if Flink, analytics, or a dozen other services consume its events.
- **Durability**: Events are persisted to disk and replicated, so data survives failures.
- **Scalability**: Kafka handles millions of events per second through horizontal scaling.
- **Replay**: Consumers can re-read historical data, enabling debugging, reprocessing, or new consumer onboarding.

## Key Concepts

### Topics
A **topic** is a named stream of records. In this project:
- `orders.raw` — Raw order events from the producer
- `orders.enriched` — Processed orders with additional fields

### Partitions
Topics are divided into **partitions** for parallelism. Each partition is an ordered, immutable sequence of records. Records within a partition have a sequential ID called an **offset**.

### Producers & Consumers
- **Producers** publish records to topics
- **Consumers** read records from topics
- **Consumer Groups** allow multiple consumers to share the workload, with each partition assigned to one consumer in the group

### Brokers
A **broker** is a single Kafka server process. A Kafka cluster is made up of one or more brokers:
- **Brokers store partitions** for topics on disk and serve read/write requests from clients.
- **Partitions are spread across brokers** so load and storage are distributed.
- In a multi-broker cluster, partitions are typically **replicated** across brokers for fault tolerance.

In this lab, you run a **single Kafka broker**, which is enough to learn the concepts, even though real production clusters usually have several brokers.

### KRaft Mode
This lab uses Kafka in **KRaft mode** (Kafka Raft), which eliminates the need for ZooKeeper. The broker handles its own metadata management using the Raft consensus protocol.

In modern production environments, **new Kafka clusters are typically deployed in KRaft mode**, and many companies are **migrating existing ZooKeeper-based clusters** to KRaft. KRaft stores all cluster metadata in an internal Raft log managed by a controller quorum, which:
- Removes the operational burden of running a separate ZooKeeper ensemble
- Gives Kafka a single, well-defined path for metadata consistency and controller failover
- Is the **recommended architecture** for new Kafka deployments going forward

```yaml
# From docker-compose.yml
KAFKA_PROCESS_ROLES: "broker,controller"
KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:29093"
```

### Offsets
An **offset** is a unique identifier for each record within a partition. Consumers track their position using offsets, enabling:
- Exactly-once or at-least-once processing semantics
- Ability to replay from a specific point

## In This Project

Our Kafka setup (`docker-compose.yml`):

```yaml
kafka:
  image: confluentinc/cp-kafka:7.5.0
  ports:
    - "9092:9092"    # External access
    - "19092:19092"  # JMX metrics
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: "broker,controller"  # KRaft mode
    KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092"
```

**Topics in this lab:**

| Topic | Purpose | Producer | Consumer |
|-------|---------|----------|----------|
| `orders.raw` | Raw order events | Python producer | Flink job |
| `orders.enriched` | Enriched orders | Flink job | Downstream apps |

Topics are created by `scripts/create-topics.sh`:
```bash
kafka-topics --create --topic orders.raw --partitions 3 --replication-factor 1
kafka-topics --create --topic orders.enriched --partitions 3 --replication-factor 1
```

## Explore It

### Kafka UI (Recommended)
Open [http://localhost:8080](http://localhost:8080) to browse topics, messages, and consumer groups visually.

### Command Line

List all topics:
```bash
docker exec streamlab-kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Describe a topic:
```bash
docker exec streamlab-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic orders.raw
```

Consume messages from the beginning:
```bash
docker exec streamlab-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders.raw \
  --from-beginning \
  --max-messages 5
```

View consumer group offsets:
```bash
docker exec streamlab-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group orders-job
```

## Learn More

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka: The Definitive Guide (O'Reilly)](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [KRaft Mode Overview](https://developer.confluent.io/learn/kraft/)

---

[← Introduction](1-01-introduction.md) | [Index](../README.md) | [Schema Registry →](1-03-schema-registry.md)

