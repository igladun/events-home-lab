## Real-time Streaming Practice Lab

This folder contains a self-contained lab to practice building a real-time
streaming pipeline using Kafka, Flink, Schema Registry, MinIO (S3-compatible
storage), Iceberg, and DynamoDB Local, plus an optional Terraform module for
AWS-style infrastructure on LocalStack.

### Overview

- Producers write order events to Kafka (`orders.raw`).
- A Flink job consumes from `orders.raw`, cleans/enriches events, and writes:
  - to Kafka (`orders.enriched`) for downstream consumers,
  - to an Iceberg table on MinIO for analytics,
  - to a DynamoDB Local table (`customer_state`) for low-latency per-customer state.

### Prerequisites

- Docker and Docker Compose
- Optional: Terraform and LocalStack for infra emulation (for `terraform/`)

### Getting started

1. Start the local stack:

   ```bash
   cd home_lab
   docker compose up -d
   ```

2. Create Kafka topics, register schemas, and create the DynamoDB table
   (all via containers):

   ```bash
   ./scripts/create-topics.sh
   ./scripts/register-schemas.sh
   ./scripts/create-dynamodb-table.sh   # uses amazon/aws-cli container, targets DynamoDB Local on :8000
   ```

3. Build the Flink job JAR using the Maven builder container:

   ```bash
   docker compose run --rm flink-job-builder mvn -f /workspace/pom.xml clean package
   ```

   Then open the Flink UI on `http://localhost:8081` and upload the shaded JAR
   from `home_lab/flink-job/target/`.

   The job expects:
   - `KAFKA_BOOTSTRAP_SERVERS` pointing to the Kafka broker (default `kafka:29092`)
   - optionally `DYNAMODB_ENDPOINT` (for DynamoDB Local use `http://dynamodb-local:8000`)

4. Use the DynamoDB Local HTTP/API (port 8000) or AWS CLI (against the
   DynamoDB Local endpoint) to inspect the `customer_state` table. You can
   either:
   - run AWS CLI from your host, or
   - use the `amazon/aws-cli` container as in `scripts/create-dynamodb-table.sh`.

5. Start the Python orders producer (optional, for generating traffic):

   ```bash
   # From the repo root, after Kafka is healthy and topics are created:
   docker compose up -d orders-producer
   ```

   This container runs a small Python app in `python-producer/` that:
   - connects to Kafka at `kafka:29092`,
   - generates dummy `OrderRaw` JSON events matching `schemas/order_raw.avsc`,
   - publishes one order to the `orders.raw` topic every 5 seconds.

6. Inspect Kafka topics and messages via Kafka UI:

   - Open `http://localhost:8080` in your browser.
   - Select the `local` cluster to browse topics (`orders.raw`, `orders.enriched`),
     partitions, consumer groups, and inspect individual messages.

7. (Optional) Initialize the Iceberg table via Flink SQL client:

```bash
# Inside the jobmanager container:
docker exec -it streamlab-flink-jobmanager ./bin/sql-client.sh
# Then run:
> SOURCE /opt/flink/sql/init-iceberg.sql;
```

### Web UIs and dashboards

- [Kafka UI](http://localhost:8080) – browse topics (`orders.raw`, `orders.enriched`), consumer groups, and messages.
- [Flink Dashboard](http://localhost:8081) – manage and monitor Flink jobs; upload the job JAR here.
- [MinIO Console](http://localhost:9001) – S3-compatible storage UI (default login `admin` / `password`).
- [DynamoDB Local Shell](http://localhost:8000/shell/) – simple web console for inspecting the `customer_state` table.
- [Prometheus UI](http://localhost:9090) – query metrics and explore targets.
- [Grafana](http://localhost:3000) – pre-provisioned dashboards (default login `admin` / `admin` unless changed).

See the individual subfolders for more detailed instructions:

- `docker-compose.yml` – local services
- `schemas/` – Avro/JSON schemas for order events
- `scripts/` – helper scripts for topics, Schema Registry, and DynamoDB Local
- `flink-job/` – Flink streaming job
- `terraform/` – optional LocalStack Terraform configuration
- `grafana/` – optional basic observability setup
- `prometheus/` – basic Prometheus config (extend with real scrape targets)
- `sql` – Flink SQL scripts (e.g. Iceberg table initialization)


