#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"

echo "Creating Kafka topics on ${BOOTSTRAP_SERVER}..."

docker exec streamlab-kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders.raw \
  --partitions 3 \
  --replication-factor 1

docker exec streamlab-kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders.enriched \
  --partitions 3 \
  --replication-factor 1

echo "Current topics:"
docker exec streamlab-kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --list




