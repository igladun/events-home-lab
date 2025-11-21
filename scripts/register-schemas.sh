#!/usr/bin/env bash
set -euo pipefail

# This script runs entirely inside containers. It execs into the
# running Schema Registry container (which already has curl installed)
# and posts the schemas from the mounted volume.

SCHEMA_REGISTRY_CONTAINER="${SCHEMA_REGISTRY_CONTAINER:-streamlab-schema-registry}"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8082}"

echo "Registering schemas with Schema Registry via container ${SCHEMA_REGISTRY_CONTAINER} (${SCHEMA_REGISTRY_URL})..."

docker exec "${SCHEMA_REGISTRY_CONTAINER}" sh -c "
  set -e
  SCHEMA_REGISTRY_URL=\"${SCHEMA_REGISTRY_URL}\"

  escape() {
    tr -d '\n' | sed 's/\"/\\\\\"/g'
  }

  RAW_SCHEMA=\$(cat /schemas/order_raw.avsc | escape)
  ENRICHED_SCHEMA=\$(cat /schemas/order_enriched.avsc | escape)

  curl -sS -X POST \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data \"{\\\"schema\\\":\\\"\${RAW_SCHEMA}\\\"}\" \
    \"\${SCHEMA_REGISTRY_URL}/subjects/orders.raw-value/versions\"

  curl -sS -X POST \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --data \"{\\\"schema\\\":\\\"\${ENRICHED_SCHEMA}\\\"}\" \
    \"\${SCHEMA_REGISTRY_URL}/subjects/orders.enriched-value/versions\"

  echo
  echo 'Registered subjects:'
  curl -sS \"\${SCHEMA_REGISTRY_URL}/subjects\"
"

