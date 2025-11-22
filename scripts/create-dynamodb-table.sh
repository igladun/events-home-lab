#!/usr/bin/env bash
set -euo pipefail

# This script uses the official amazon/aws-cli image so you don't
# need the AWS CLI installed locally.

ENDPOINT_URL="${ENDPOINT_URL:-http://dynamodb-local:8000}"
TABLE_NAME="${TABLE_NAME:-customer_state}"
AWS_CLI_IMAGE="${AWS_CLI_IMAGE:-amazon/aws-cli:2.17.59}"
NETWORK="${NETWORK:-events-home-lab_stream-network}"

echo "Creating DynamoDB table ${TABLE_NAME} on ${ENDPOINT_URL} via container ${AWS_CLI_IMAGE} (network ${NETWORK})..."

docker run --rm \
  --network "${NETWORK}" \
  -e AWS_REGION="us-east-1" \
  -e AWS_ACCESS_KEY_ID="test" \
  -e AWS_SECRET_ACCESS_KEY="test" \
  "${AWS_CLI_IMAGE}" \
  dynamodb create-table \
  --endpoint-url "${ENDPOINT_URL}" \
  --table-name "${TABLE_NAME}" \
  --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=customer_id,AttributeType=S \
  --key-schema AttributeName=customer_id,KeyType=HASH || true

echo "Listing tables:"
docker run --rm \
  --network "${NETWORK}" \
  -e AWS_REGION="us-east-1" \
  -e AWS_ACCESS_KEY_ID="test" \
  -e AWS_SECRET_ACCESS_KEY="test" \
  "${AWS_CLI_IMAGE}" \
  dynamodb list-tables --endpoint-url "${ENDPOINT_URL}"

