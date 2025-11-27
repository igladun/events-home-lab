# Lesson 0: Introduction to the Streaming Lab

Welcome to the Real-time Streaming Practice Lab! This mini-course will guide you through each component of a modern event-driven data pipeline.

## What You'll Learn

By the end of this course, you'll understand:

- How events flow through a streaming architecture
- The role of each service in the data pipeline
- Key concepts behind Kafka, Flink, Iceberg, and more
- How to explore and interact with each component

## The Big Picture

This lab simulates a real-world e-commerce order processing system. Here's what happens:

```
┌─────────────────┐     ┌─────────────┐     ┌─────────────────┐
│ Python Producer │────▶│    Kafka    │────▶│   Apache Flink  │
│  (Order Events) │     │ orders.raw  │     │  (Processing)   │
└─────────────────┘     └─────────────┘     └────────┬────────┘
                                                     │
                        ┌────────────────────────────┼────────────────────────────┐
                        │                            │                            │
                        ▼                            ▼                            ▼
               ┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
               │      Kafka      │         │     Iceberg     │         │    DynamoDB     │
               │ orders.enriched │         │  (on MinIO)     │         │ (Customer State)│
               └─────────────────┘         └─────────────────┘         └─────────────────┘
```

## Data Flow Explained

1. **Event Generation**: A Python producer generates fake order events (order ID, customer, amount, currency, status) and publishes them to Kafka.

2. **Message Broker**: Kafka receives events on the `orders.raw` topic. Schema Registry ensures all messages follow a defined schema.

3. **Stream Processing**: Apache Flink consumes raw orders, enriches them (adds EUR conversion, timestamps), and routes them to three destinations:
   - **Kafka** (`orders.enriched`): For downstream consumers
   - **Iceberg Tables** (on MinIO): For analytics and historical queries
   - **DynamoDB**: For real-time per-customer state aggregations

4. **Observability**: Prometheus scrapes metrics from services, and Grafana visualizes them in dashboards.

## Services at a Glance

| Service | Port | Purpose |
|---------|------|---------|
| Kafka | 9092 | Event streaming platform |
| Schema Registry | 8082 | Schema management for Kafka |
| Flink JobManager | 8081 | Stream processing orchestration |
| MinIO | 9000/9001 | S3-compatible object storage |
| Iceberg REST | 8181 | Table catalog for analytics |
| DynamoDB Local | 8000 | NoSQL database for state |
| Prometheus | 9090 | Metrics collection |
| Grafana | 3000 | Dashboards and visualization |
| Kafka UI | 8080 | Kafka management interface |

## Prerequisites

Before starting, ensure you have:

- Docker and Docker Compose installed
- At least 8GB of RAM allocated to Docker
- Ports 3000, 8000, 8080-8082, 8181, 9000-9001, 9090, 9092 available

## How to Use This Course

1. Start the services: `docker compose up -d`
2. Follow the lessons in order (01 through 11)
3. Each lesson includes hands-on exploration tasks
4. The final lesson ties everything together

## Lesson Index

| # | Lesson | Topic |
|---|--------|-------|
| 01 | [Kafka](01-kafka.md) | Event streaming fundamentals |
| 02 | [Schema Registry](02-schema-registry.md) | Schema management |
| 03 | [Flink](03-flink.md) | Stream processing |
| 04 | [MinIO](04-minio.md) | Object storage |
| 05 | [Iceberg](05-iceberg.md) | Table format for analytics |
| 06 | [DynamoDB](06-dynamodb.md) | NoSQL state store |
| 07 | [Prometheus](07-prometheus.md) | Metrics collection |
| 08 | [Grafana](08-grafana.md) | Visualization |
| 09 | [Kafka UI](09-kafka-ui.md) | Kafka management |
| 10 | [Python Producer](10-python-producer.md) | Event generation |
| 11 | [Putting It Together](11-putting-it-together.md) | Architecture recap |

---

**Next:** [Lesson 1 - Apache Kafka](01-kafka.md)

