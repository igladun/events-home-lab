#!/usr/bin/env bash
#
# StreamLab Init Script
# This script is run by the init container to set up the entire pipeline:
# - Creates Kafka topics
# - Registers Avro schemas
# - Creates DynamoDB table
# - Submits the Flink job
#
set -euo pipefail

echo "=========================================="
echo "StreamLab Init: Starting setup..."
echo "=========================================="

# ----------------------------------------
# Wait for services to be ready
# ----------------------------------------
echo "[1/5] Waiting for services to be healthy..."

# Wait for Kafka
until kafka-topics --bootstrap-server kafka:29092 --list > /dev/null 2>&1; do
  echo "  Waiting for Kafka..."
  sleep 2
done
echo "  ✓ Kafka is ready"

# Wait for Schema Registry
until curl -sf http://schema-registry:8082/ > /dev/null 2>&1; do
  echo "  Waiting for Schema Registry..."
  sleep 2
done
echo "  ✓ Schema Registry is ready"

# Wait for DynamoDB Local
until curl -sf -X POST http://dynamodb-local:8000 \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -H 'X-Amz-Target: DynamoDB_20120810.ListTables' \
  -H 'Authorization: AWS4-HMAC-SHA256 Credential=fake/20250101/us-east-1/dynamodb/aws4_request' \
  -d '{}' 2>&1 | grep -q TableNames; do
  echo "  Waiting for DynamoDB Local..."
  sleep 2
done
echo "  ✓ DynamoDB Local is ready"

# Wait for Flink JobManager
until curl -sf http://flink-jobmanager:8081/ > /dev/null 2>&1; do
  echo "  Waiting for Flink JobManager..."
  sleep 2
done
echo "  ✓ Flink JobManager is ready"

# MinIO bucket is created by minio-init container (dependency)
echo "  ✓ MinIO bucket ready (created by minio-init)"

# ----------------------------------------
# Create Kafka topics
# ----------------------------------------
echo ""
echo "[2/5] Creating Kafka topics..."

kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders.raw \
  --partitions 3 \
  --replication-factor 1

kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders.enriched \
  --partitions 3 \
  --replication-factor 1

echo "  ✓ Topics created: orders.raw, orders.enriched"

# ----------------------------------------
# Register Avro schemas
# ----------------------------------------
echo ""
echo "[3/5] Registering Avro schemas..."

escape_schema() {
  tr -d '\n' | sed 's/"/\\"/g'
}

RAW_SCHEMA=$(cat /schemas/order_raw.avsc | escape_schema)
ENRICHED_SCHEMA=$(cat /schemas/order_enriched.avsc | escape_schema)

curl -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data "{\"schema\":\"${RAW_SCHEMA}\"}" \
  "http://schema-registry:8082/subjects/orders.raw-value/versions" > /dev/null

curl -sS -X POST \
  -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data "{\"schema\":\"${ENRICHED_SCHEMA}\"}" \
  "http://schema-registry:8082/subjects/orders.enriched-value/versions" > /dev/null

echo "  ✓ Schemas registered: orders.raw-value, orders.enriched-value"

# ----------------------------------------
# Create DynamoDB table
# ----------------------------------------
echo ""
echo "[4/5] Creating DynamoDB table..."

# Use DynamoDB HTTP API directly (no AWS CLI needed)
curl -sS -X POST "http://dynamodb-local:8000/" \
  -H "Content-Type: application/x-amz-json-1.0" \
  -H "X-Amz-Target: DynamoDB_20120810.CreateTable" \
  -H "Authorization: AWS4-HMAC-SHA256 Credential=fake/20250101/us-east-1/dynamodb/aws4_request" \
  -d '{
    "TableName": "customer_state",
    "KeySchema": [{"AttributeName": "customer_id", "KeyType": "HASH"}],
    "AttributeDefinitions": [{"AttributeName": "customer_id", "AttributeType": "S"}],
    "BillingMode": "PAY_PER_REQUEST"
  }' > /dev/null 2>&1 || echo "  (Table may already exist)"

echo "  ✓ DynamoDB table ready: customer_state"

# ----------------------------------------
# Submit Flink job
# ----------------------------------------
echo ""
echo "[5/5] Submitting Flink job..."

# Check if JAR exists
JAR_PATH="/jars/flink-orders-job-0.1.0-SNAPSHOT.jar"
if [ -f "$JAR_PATH" ]; then
  # Upload JAR to Flink
  echo "  Uploading JAR to Flink..."
  UPLOAD_RESPONSE=$(curl -sS -X POST -H "Expect:" \
    -F "jarfile=@${JAR_PATH}" \
    "http://flink-jobmanager:8081/jars/upload" 2>&1)
  
  # Extract JAR ID from response (filename field contains full path, get basename)
  JAR_ID=$(echo "$UPLOAD_RESPONSE" | sed -n 's/.*"filename":"\([^"]*\)".*/\1/p' | sed 's|.*/||')
  
  if [ -n "$JAR_ID" ]; then
    echo "  Submitting job..."
    curl -sS -X POST \
      -H "Content-Type: application/json" \
      -d '{"entryClass":"com.example.streamlab.OrdersJob"}' \
      "http://flink-jobmanager:8081/jars/${JAR_ID}/run" > /dev/null 2>&1
    echo "  ✓ Flink job submitted successfully"
  else
    echo "  ⚠ Could not upload JAR. Submit manually via http://localhost:8081"
  fi
else
  echo "  ⚠ JAR not found at ${JAR_PATH}"
  echo "    Build it with: make build-flink"
  echo "    Then restart: docker compose up -d"
fi

# ----------------------------------------
# Done
# ----------------------------------------
echo ""
echo "=========================================="
echo "StreamLab Init: Setup complete!"
echo "=========================================="
echo ""
echo "Web UIs:"
echo "  • Kafka UI:      http://localhost:8080"
echo "  • Flink:         http://localhost:8081"
echo "  • MinIO:         http://localhost:9001"
echo "  • Grafana:       http://localhost:3000"
echo "  • Prometheus:    http://localhost:9090"
echo ""

