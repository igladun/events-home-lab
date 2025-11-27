# Lesson 11: Putting It All Together

Congratulations on completing the lessons! Now let's see how all the pieces work together as a complete streaming data platform.

## The Complete Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              STREAMING DATA PLATFORM                             │
├─────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│  ┌──────────────┐                                                               │
│  │   Python     │                                                               │
│  │  Producer    │─────────┐                                                     │
│  │ (orders.raw) │         │                                                     │
│  └──────────────┘         ▼                                                     │
│                    ┌─────────────┐     ┌──────────────────┐                     │
│                    │    Kafka    │     │  Schema Registry │                     │
│                    │             │◀───▶│  (Avro schemas)  │                     │
│                    │ orders.raw  │     └──────────────────┘                     │
│                    └──────┬──────┘                                              │
│                           │                                                      │
│                           ▼                                                      │
│                    ┌─────────────────────────────────────┐                      │
│                    │         Apache Flink                │                      │
│                    │  ┌─────────┐    ┌────────────────┐  │                      │
│                    │  │ Source  │───▶│ Enrich (map)   │  │                      │
│                    │  └─────────┘    └───────┬────────┘  │                      │
│                    │                         │           │                      │
│                    │         ┌───────────────┼───────────┤                      │
│                    │         │               │           │                      │
│                    │         ▼               ▼           │                      │
│                    │  ┌───────────┐   ┌───────────┐      │                      │
│                    │  │ Kafka     │   │ KeyBy +   │      │                      │
│                    │  │ Sink      │   │ Window    │      │                      │
│                    │  └─────┬─────┘   └─────┬─────┘      │                      │
│                    │        │               │            │                      │
│                    └────────┼───────────────┼────────────┘                      │
│                             │               │                                    │
│                             ▼               ▼                                    │
│                    ┌──────────────┐  ┌──────────────┐                           │
│                    │    Kafka     │  │   DynamoDB   │                           │
│                    │orders.enriched│ │customer_state│                           │
│                    └──────────────┘  └──────────────┘                           │
│                                                                                  │
│  ┌─────────────────────── Storage Layer ──────────────────────┐                │
│  │                                                             │                │
│  │  ┌─────────────┐         ┌─────────────┐                   │                │
│  │  │   MinIO     │◀───────▶│   Iceberg   │                   │                │
│  │  │ (S3 store)  │         │  (Tables)   │                   │                │
│  │  └─────────────┘         └─────────────┘                   │                │
│  │                                                             │                │
│  └─────────────────────────────────────────────────────────────┘                │
│                                                                                  │
│  ┌─────────────────── Observability Layer ────────────────────┐                │
│  │                                                             │                │
│  │  ┌─────────────┐         ┌─────────────┐   ┌────────────┐  │                │
│  │  │ Prometheus  │────────▶│   Grafana   │   │  Kafka UI  │  │                │
│  │  │ (metrics)   │         │ (dashboards)│   │  (browse)  │  │                │
│  │  └─────────────┘         └─────────────┘   └────────────┘  │                │
│  │                                                             │                │
│  └─────────────────────────────────────────────────────────────┘                │
│                                                                                  │
└─────────────────────────────────────────────────────────────────────────────────┘
```

## Data Flow Walkthrough

Let's trace a single order from creation to storage:

### Step 1: Event Generation
```python
# Python Producer creates an order
{
  "order_id": "ord-12345",
  "customer_id": "cust-42",
  "status": "CREATED",
  "currency": "USD",
  "amount": 150.00,
  "event_time": 1700000000000
}
```

### Step 2: Kafka Ingestion
- Producer publishes to `orders.raw` topic
- Kafka assigns partition based on `order_id` key
- Message persisted to disk with offset

### Step 3: Schema Validation
- Schema Registry validates message format
- Assigns schema ID for efficient serialization
- Ensures backward/forward compatibility

### Step 4: Flink Processing
```java
// Consume from Kafka
DataStream<String> raw = env.addSource(kafkaSource);

// Enrich: Add EUR amount and ingest timestamp
DataStream<String> enriched = raw.map(JsonOrderTransforms::enrichOrder);
// Result: {"...", "amount_eur": 135.00, "ingest_time": 1700000001000}

// Route to Kafka sink
enriched.sinkTo(kafkaSink);

// Aggregate by customer (5-minute windows)
enriched
    .map(JsonOrderTransforms::toCustomerAmount)
    .keyBy(t -> t.f0)
    .timeWindow(Time.minutes(5))
    .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1))
    .addSink(dynamoDbSink);
```

### Step 5: Multi-Destination Output

**Kafka (`orders.enriched`):**
- Real-time feed for downstream consumers
- Analytics, alerting, other microservices

**DynamoDB (`customer_state`):**
- Per-customer running totals
- Low-latency serving queries
- Updated every 5-minute window

**Iceberg (on MinIO):**
- Historical archive for analytics
- SQL-queryable via Flink/Spark/Trino
- Time-travel for auditing

## Running the Complete Pipeline

### 1. Start All Services
```bash
docker compose up -d
```

### 2. Create Topics and Tables
```bash
./scripts/create-topics.sh
./scripts/register-schemas.sh
./scripts/create-dynamodb-table.sh
```

### 3. Build and Deploy Flink Job
```bash
# Build JAR
docker compose run --rm flink-job-builder mvn -f /workspace/pom.xml clean package

# Copy to jars folder
cp flink-job/target/flink-orders-job-0.1.0-SNAPSHOT.jar jars/

# Submit via Flink UI at http://localhost:8081
# Or via CLI:
docker exec streamlab-flink-jobmanager ./bin/flink run \
  /opt/flink/jars/flink-orders-job-0.1.0-SNAPSHOT.jar
```

### 4. Initialize Iceberg (Optional)
```bash
docker exec -it streamlab-flink-jobmanager ./bin/sql-client.sh
# Then: SOURCE /opt/flink/sql/init-iceberg.sql;
```

### 5. Start Event Generation
```bash
docker compose up -d orders-producer
```

### 6. Observe the Pipeline

| What to Check | Where |
|---------------|-------|
| Raw orders arriving | [Kafka UI](http://localhost:8080) → `orders.raw` |
| Enriched orders | [Kafka UI](http://localhost:8080) → `orders.enriched` |
| Flink job running | [Flink Dashboard](http://localhost:8081) |
| Customer totals | DynamoDB scan (see below) |
| Data files | [MinIO Console](http://localhost:9001) → `warehouse` bucket |
| Metrics | [Prometheus](http://localhost:9090) |
| Dashboards | [Grafana](http://localhost:3000) |

### 7. Query Customer State
```bash
docker run --rm \
  --network events-home-lab_stream-network \
  -e AWS_REGION=us-east-1 \
  -e AWS_ACCESS_KEY_ID=test \
  -e AWS_SECRET_ACCESS_KEY=test \
  amazon/aws-cli \
  dynamodb scan \
    --table-name customer_state \
    --endpoint-url http://dynamodb-local:8000
```

## Service Reference

| Service | Port | URL | Purpose |
|---------|------|-----|---------|
| Kafka | 9092 | - | Event streaming |
| Schema Registry | 8082 | http://localhost:8082 | Schema management |
| Kafka UI | 8080 | http://localhost:8080 | Kafka browser |
| Flink JobManager | 8081 | http://localhost:8081 | Stream processing |
| MinIO API | 9000 | - | Object storage API |
| MinIO Console | 9001 | http://localhost:9001 | Storage browser |
| Iceberg REST | 8181 | http://localhost:8181 | Table catalog |
| DynamoDB Local | 8000 | http://localhost:8000/shell/ | NoSQL database |
| Prometheus | 9090 | http://localhost:9090 | Metrics |
| Grafana | 3000 | http://localhost:3000 | Dashboards |

## Key Takeaways

### Event-Driven Architecture
- Events (not requests) drive the system
- Decoupled services communicate via Kafka
- Replay and reprocessing are possible

### Lambda/Kappa Architecture Elements
- **Speed Layer**: Kafka → Flink → DynamoDB (real-time)
- **Batch Layer**: Kafka → Flink → Iceberg (analytics)
- Single pipeline serves both (Kappa-style)

### Schema Evolution
- Schema Registry enforces contracts
- Backward-compatible changes don't break consumers
- Schemas document your data

### State Management
- Flink maintains windowed state
- DynamoDB serves aggregated state
- Iceberg provides historical state

### Observability
- Prometheus collects metrics
- Grafana visualizes health
- Kafka UI enables debugging

## Extending the Lab

Ideas for further exploration:

1. **Add Alerting**: Configure Prometheus alerts for high consumer lag
2. **Build Dashboards**: Create Grafana dashboards for order metrics
3. **Schema Evolution**: Add a new field to `OrderEnriched` and update consumers
4. **Exactly-Once**: Enable Flink checkpointing to Iceberg
5. **Join Streams**: Add a customer enrichment stream and join with orders
6. **CDC Integration**: Add Debezium to capture database changes
7. **ML Integration**: Add a fraud detection model in the Flink pipeline

## Cleanup

```bash
# Stop all services
docker compose down

# Remove volumes (delete all data)
docker compose down -v

# Remove built images
docker compose down --rmi local
```

## What You've Learned

Through this lab, you've gained hands-on experience with:

- **Apache Kafka**: Event streaming and message brokering
- **Schema Registry**: Schema management and evolution
- **Apache Flink**: Stateful stream processing
- **MinIO**: S3-compatible object storage
- **Apache Iceberg**: Modern table format for analytics
- **DynamoDB**: NoSQL database for serving state
- **Prometheus**: Metrics collection and monitoring
- **Grafana**: Visualization and dashboards
- **Kafka UI**: Kafka cluster management

These technologies form the foundation of modern data platforms at companies like Netflix, Uber, LinkedIn, and Airbnb.

---

**Previous:** [Lesson 10 - Python Producer](10-python-producer.md) | **Back to:** [Introduction](00-introduction.md)

