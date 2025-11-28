#!/bin/bash
# =============================================================================
# DuckDB Query Tool for Iceberg Tables (Docker)
# =============================================================================
# Runs DuckDB in a lightweight container connected to the StreamLab network
#
# Usage:
#   ./scripts/query.sh              # Interactive shell
#   ./scripts/query.sh "SELECT ..."  # Run single query
# =============================================================================

set -e

# DuckDB initialization SQL - uses internal Docker network addresses
INIT_SQL="
INSTALL iceberg;
INSTALL httpfs;
LOAD iceberg;
LOAD httpfs;
SET s3_endpoint='minio:9000';
SET s3_access_key_id='admin';
SET s3_secret_access_key='password';
SET s3_url_style='path';
SET s3_use_ssl=false;
SET unsafe_enable_version_guessing=true;
CREATE OR REPLACE VIEW orders_enriched AS SELECT * FROM iceberg_scan('s3://warehouse/analytics/orders_enriched');
SELECT 'DuckDB connected - query with: SELECT * FROM orders_enriched LIMIT 10;' as status;
"

# Run DuckDB in Docker container
if [ -n "$1" ]; then
    # Run provided query (non-interactive)
    docker run --rm \
        --network streamlab-network \
        datacatering/duckdb:v1.2.1 \
        -c "$INIT_SQL $1"
else
    # Interactive mode
    echo "Starting DuckDB container connected to StreamLab network..."
    echo ""
    docker run --rm -it \
        --network streamlab-network \
        datacatering/duckdb:v1.2.1 \
        -cmd "$INIT_SQL"
fi
