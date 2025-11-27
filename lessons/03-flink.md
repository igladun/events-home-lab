# Lesson 3: Apache Flink

## What is it?

Apache Flink is a distributed stream processing framework designed for stateful computations over unbounded (streaming) and bounded (batch) data. It processes events in real-time with exactly-once guarantees and supports complex event processing, windowing, and state management.

Unlike batch systems that process data in chunks, Flink processes each event as it arrives, enabling sub-second latency for real-time applications.

## Why do we use it?

Flink solves the challenge of processing continuous data streams reliably:

- **True Streaming**: Event-by-event processing (not micro-batches) for lowest latency
- **Stateful Processing**: Maintains state (e.g., running totals) across events with fault tolerance
- **Exactly-Once Semantics**: Guarantees each event is processed exactly once, even during failures
- **Windowing**: Group events by time or count for aggregations (tumbling, sliding, session windows)
- **Scalability**: Distributes processing across a cluster with automatic load balancing

## Key Concepts

### JobManager & TaskManager

Flink uses a master-worker architecture:

- **JobManager**: The coordinator that schedules tasks, manages checkpoints, and handles failures
- **TaskManager**: Workers that execute the actual stream processing operators

```
┌─────────────────┐
│   JobManager    │  ← Coordinates, schedules, checkpoints
└────────┬────────┘
         │
    ┌────┴────┐
    ▼         ▼
┌────────┐ ┌────────┐
│  Task  │ │  Task  │  ← Execute operators in parallel
│Manager │ │Manager │
└────────┘ └────────┘
```

### DataStream API
The core API for stream processing. You build a pipeline by chaining operators:

```java
DataStream<String> stream = env.addSource(kafkaSource);

stream
    .map(value -> transform(value))      // Transform each element
    .keyBy(value -> value.getKey())      // Partition by key
    .window(TumblingEventTimeWindows.of(Time.minutes(5)))  // Group into windows
    .reduce((a, b) -> aggregate(a, b))   // Aggregate within window
    .addSink(sink);                      // Write output
```

### Operators
Common stream operators:

| Operator | Description |
|----------|-------------|
| `map()` | Transform each element 1:1 |
| `filter()` | Keep elements matching condition |
| `keyBy()` | Partition stream by key (required for aggregations) |
| `window()` | Group elements into time/count windows |
| `reduce()` | Combine elements in a window |
| `process()` | Low-level access for complex logic |

### Windows
Windows group streaming data for aggregations:

- **Tumbling Windows**: Fixed-size, non-overlapping (e.g., every 5 minutes)
- **Sliding Windows**: Fixed-size, overlapping (e.g., 10-min window every 5 minutes)
- **Session Windows**: Dynamic size based on activity gaps

### State & Checkpoints
Flink maintains **state** (e.g., running totals) that survives failures through **checkpoints** — periodic snapshots of state to durable storage.

### Parallelism
Flink distributes work across **parallel instances** of each operator. The `keyBy()` operator ensures all events with the same key go to the same parallel instance.

## In This Project

Our Flink setup uses two containers:

```yaml
# JobManager - orchestrates the job
flink-jobmanager:
  image: flink:1.20.0-scala_2.12-java11
  ports:
    - "8081:8081"  # Web UI
  command: jobmanager
  environment:
    KAFKA_BOOTSTRAP_SERVERS: "kafka:29092"
    DYNAMODB_ENDPOINT: "http://dynamodb-local:8000"

# TaskManager - executes operators
flink-taskmanager:
  command: taskmanager
  depends_on:
    - flink-jobmanager
```

### The Orders Job

The Flink job (`OrdersJob.java`) implements this pipeline:

```
orders.raw (Kafka) 
    │
    ▼
┌─────────────────────────┐
│   enrichOrder()         │  Add amount_eur, ingest_time
└─────────────────────────┘
    │
    ├────────────────────┬───────────────────────────────┐
    ▼                    ▼                               ▼
┌──────────────┐  ┌─────────────────┐    ┌─────────────────────────┐
│orders.enriched│  │  Iceberg Table  │    │  Aggregate by customer  │
│   (Kafka)    │  │    (MinIO)      │    │  (5-minute windows)     │
└──────────────┘  └─────────────────┘    └───────────┬─────────────┘
                                                     ▼
                                         ┌─────────────────────────┐
                                         │  DynamoDB (customer     │
                                         │  totals)                │
                                         └─────────────────────────┘
```

Key parts of the job:

```java
// Source: Read from Kafka
DataStream<String> rawStream = env.addSource(kafkaSource);

// Transformation: Enrich each order
DataStream<String> enrichedStream = rawStream
    .map(JsonOrderTransforms::enrichOrder);

// Sink 1: Write to Kafka
enrichedStream.sinkTo(kafkaSink);

// Sink 2: Write to Iceberg (MinIO) for analytics
IcebergOrdersSink.addSink(enrichedStream, icebergCatalogUri, s3Endpoint);

// Aggregation: Sum by customer in 5-minute windows
DataStream<Tuple2<String, Double>> customerTotals = enrichedStream
    .map(JsonOrderTransforms::toCustomerAmount)
    .keyBy(value -> value.f0)             // Key by customer_id
    .timeWindow(Time.minutes(5))          // 5-minute tumbling window
    .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));  // Sum amounts

// Sink 3: Write aggregates to DynamoDB
customerTotals.addSink(new CustomerStateDynamoDbSink("customer_state"));
```

## Explore It

### Flink Web UI
Open [http://localhost:8081](http://localhost:8081) to:
- View running and completed jobs
- Inspect job topology and parallelism
- Monitor throughput and latency metrics
- Check checkpoint history

### Submit a Job

Build the JAR:
```bash
docker compose run --rm flink-job-builder mvn -f /workspace/pom.xml clean package
```

Copy to jars folder:
```bash
cp flink-job/target/flink-orders-job-0.1.0-SNAPSHOT.jar jars/
```

Submit via UI or CLI:
```bash
docker exec streamlab-flink-jobmanager ./bin/flink run \
  /opt/flink/jars/flink-orders-job-0.1.0-SNAPSHOT.jar
```

### Cancel a Job
```bash
# List running jobs
docker exec streamlab-flink-jobmanager ./bin/flink list

# Cancel by job ID
docker exec streamlab-flink-jobmanager ./bin/flink cancel <job-id>
```

### SQL Client
Flink also has a SQL interface for ad-hoc queries:
```bash
docker exec -it streamlab-flink-jobmanager ./bin/sql-client.sh
```

## Learn More

- [Apache Flink Documentation](https://nightlies.apache.org/flink/flink-docs-stable/)
- [Flink DataStream API](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/overview/)
- [Stateful Stream Processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/)
- [Flink Kafka Connector](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/)

---

[← Schema Registry](02-schema-registry.md) | [Index](../README.md) | [MinIO →](04-minio.md)

