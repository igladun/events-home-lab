# Track 1 – Lesson 1: Introduction to the Streaming Lab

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

| Service | Purpose |
|---------|---------|
| Kafka | Event streaming platform |
| Schema Registry | Schema management for Kafka |
| Flink JobManager | Stream processing orchestration |
| MinIO | S3-compatible object storage |
| Iceberg REST | Table catalog for analytics |
| DynamoDB Local | NoSQL database |
| Prometheus | Metrics collection |
| Grafana | Dashboards and visualization |
| Kafka UI | Kafka management interface |

For ports and URLs, see the **Web UIs** section in the main [README](../README.md) and the detailed **Service Reference** table in [Lesson 1-10](1-10-putting-it-together.md).

## Prerequisites

Before starting, make sure your environment meets the **Prerequisites** described in the main [README](../README.md) (Docker, RAM, and required ports).

## How to Use This Course

1. Start the services: `docker compose up -d`
2. Work through **Track 1 – Data & Streaming** lessons in order
3. Optionally explore **Track 2 – Monitoring & Observability** afterwards
4. Each lesson includes hands-on exploration tasks
5. The final Track 1 lesson ties everything together

## Lesson Index

### Track 1 – Data & Streaming

| # | Lesson | Topic |
|---|--------|-------|
| 1-01 | [Introduction](1-01-introduction.md) | Overview and architecture |
| 1-02 | [Kafka](1-02-kafka.md) | Event streaming fundamentals |
| 1-03 | [Schema Registry](1-03-schema-registry.md) | Schema management |
| 1-04 | [Kafka UI](1-04-kafka-ui.md) | Inspecting topics, messages, and consumers |
| 1-05 | [Flink](1-05-flink.md) | Stream processing |
| 1-06 | [MinIO](1-06-minio.md) | Object storage |
| 1-07 | [Iceberg](1-07-iceberg.md) | Table format for analytics |
| 1-08 | [DynamoDB](1-08-dynamodb.md) | NoSQL state store |
| 1-09 | [Python Producer](1-09-python-producer.md) | Event generation |
| 1-10 | [Putting It Together](1-10-putting-it-together.md) | End-to-end pipeline recap |

### Track 2 – Monitoring & Observability

| # | Lesson | Topic |
|---|--------|-------|
| 2-01 | [Prometheus](2-01-prometheus.md) | Metrics collection |
| 2-02 | [Grafana](2-02-grafana.md) | Dashboards and visualization |

---

[Index](../README.md) | [Kafka →](1-02-kafka.md)

