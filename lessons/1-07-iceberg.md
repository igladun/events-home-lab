# Track 1 – Lesson 7: Apache Iceberg

## What is it?

Apache Iceberg is an open table format for large analytic datasets. It sits between your compute engine (Flink, Spark, Trino) and your storage layer (MinIO/S3), providing a structured way to manage data files with features traditionally found only in databases.

Think of Iceberg as adding a "table abstraction" on top of object storage — instead of managing raw Parquet/ORC files, you work with tables that support schema evolution, transactions, and time travel.

## Why do we use it?

Iceberg solves the "data lake chaos" problem:

- **ACID Transactions**: Concurrent writes and reads without corruption or partial results
- **Schema Evolution**: Add, drop, rename, or reorder columns without rewriting data
- **Time Travel**: Query historical snapshots of your data (rollback, auditing, debugging)
- **Hidden Partitioning**: Partition data efficiently without exposing partition columns in queries
- **Engine Agnostic**: Same table readable by Flink, Spark, Trino, Presto, Dremio, etc.

## Key Concepts

### Table Format
Iceberg defines how data is organized:

```
s3://warehouse/analytics/orders_enriched/
├── metadata/
│   ├── v1.metadata.json      ← Table schema, partitions, snapshots
│   ├── v2.metadata.json
│   └── snap-12345.avro       ← Snapshot manifest
└── data/
    ├── customer_id=cust-1/
    │   └── part-00001.parquet
    └── customer_id=cust-2/
        └── part-00002.parquet
```

### Snapshots
Every write creates a new **snapshot** — an immutable point-in-time view of the table. Snapshots enable:
- Atomic commits (all-or-nothing writes)
- Time travel queries
- Rollback to previous states

### Metadata Files
Iceberg tracks everything in **metadata JSON files**:
- Current schema
- Partition spec
- List of snapshots
- Pointers to data files

This metadata layer is what enables engine-agnostic access.

### Catalogs
A **catalog** is a service that tracks Iceberg tables (like a database catalog). This lab uses the **REST Catalog**:

```
┌─────────────┐     ┌──────────────────┐     ┌───────────┐
│   Flink     │────▶│  Iceberg REST    │────▶│   MinIO   │
│   Query     │     │    Catalog       │     │ (Storage) │
└─────────────┘     └──────────────────┘     └───────────┘
```

### Partitioning
Iceberg supports **hidden partitioning** — you define partition transforms (year, month, bucket, truncate), but queries don't need to reference partition columns:

```sql
-- Partitioned by customer_id, but query is partition-unaware
SELECT * FROM orders_enriched WHERE customer_id = 'cust-42';
-- Iceberg automatically prunes to relevant partitions
```

### Time Travel
Query data as it existed at a specific snapshot or timestamp:

```sql
-- Query by snapshot ID
SELECT * FROM orders_enriched VERSION AS OF 12345;

-- Query by timestamp
SELECT * FROM orders_enriched TIMESTAMP AS OF '2024-01-15 10:00:00';
```

## In This Project

Our Iceberg setup uses the REST Catalog:

```yaml
iceberg-rest:
  image: tabulario/iceberg-rest:0.7.0
  ports:
    - "8181:8181"
  environment:
    CATALOG_WAREHOUSE: s3://warehouse/
    CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
    CATALOG_S3_ENDPOINT: http://minio:9000
```

**Integration with Flink:**

The `sql/init-iceberg.sql` script creates the catalog and table:

```sql
-- Create Iceberg catalog pointing to REST service
CREATE CATALOG streamlab_iceberg WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://warehouse/'
);

USE CATALOG streamlab_iceberg;
CREATE DATABASE IF NOT EXISTS analytics;

-- Create orders table partitioned by customer
CREATE TABLE orders_enriched (
  order_id STRING,
  customer_id STRING,
  status STRING,
  currency STRING,
  amount DOUBLE,
  amount_eur DOUBLE,
  event_time TIMESTAMP_LTZ(3),
  ingest_time TIMESTAMP_LTZ(3)
) PARTITIONED BY (customer_id);
```

**Data Flow:**
```
Flink Job ──▶ Iceberg Table ──▶ Parquet files in MinIO
                                   │
                                   ▼
                            Query engines (Flink SQL, Spark, Trino)
```

The Flink job automatically creates the `analytics.orders_enriched` table and writes enriched orders as Parquet files to MinIO. No manual setup required!

## Explore It

### Verify Data in MinIO

Once the pipeline is running, open the [MinIO Console](http://localhost:9001) (admin/password) and navigate to the `warehouse` bucket. You should see:

```
warehouse/
├── analytics/
│   └── orders_enriched/
│       ├── metadata/
│       │   ├── v1.metadata.json
│       │   ├── snap-*.avro
│       │   └── ...
│       └── data/
│           └── *.parquet
```

### Initialize the Catalog (for SQL queries)

To query the data via Flink SQL, start the SQL client:
```bash
docker exec -it streamlab-flink-jobmanager ./bin/sql-client.sh
```

Then initialize the catalog:
```sql
SOURCE /opt/flink/sql/init-iceberg.sql;
```

### Query the Table

In Flink SQL client:
```sql
USE CATALOG streamlab_iceberg;
USE analytics;

-- See table structure
DESCRIBE orders_enriched;

-- Query data
SELECT * FROM orders_enriched LIMIT 10;

-- Aggregate by customer
SELECT customer_id, SUM(amount_eur) as total
FROM orders_enriched
GROUP BY customer_id;
```

### Query with DuckDB (Recommended)

DuckDB provides a lightweight, fast alternative to query Iceberg tables directly from your terminal. It runs in a small Docker container (~50MB) connected to the StreamLab network.

**Query your data:**
```bash
make query
```

This opens an interactive SQL shell with the `orders_enriched` view pre-configured:

```sql
-- Sample queries in DuckDB
SELECT * FROM orders_enriched LIMIT 10;

-- Aggregate by customer
SELECT customer_id, 
       COUNT(*) as order_count,
       SUM(amount_eur) as total_eur
FROM orders_enriched 
GROUP BY customer_id
ORDER BY total_eur DESC;

-- Filter by status
SELECT * FROM orders_enriched WHERE status = 'completed';

-- Time-based analysis
SELECT DATE_TRUNC('hour', event_time) as hour,
       COUNT(*) as orders
FROM orders_enriched
GROUP BY 1
ORDER BY 1;
```

DuckDB features:
- Runs in a lightweight Docker container (no local install needed)
- Interactive CLI with syntax highlighting and tab completion
- Fast columnar query execution
- Export results: `.mode csv` then query, or `COPY ... TO 'file.csv'`
- Direct Parquet/Iceberg support

### Iceberg REST API

Check catalog health:
```bash
curl http://localhost:8181/v1/config
```

List namespaces (databases):
```bash
curl http://localhost:8181/v1/namespaces
```

List tables in analytics namespace:
```bash
curl http://localhost:8181/v1/namespaces/analytics/tables
```

Get table metadata:
```bash
curl http://localhost:8181/v1/namespaces/analytics/tables/orders_enriched
```

### View Data in MinIO

Open [http://localhost:9001](http://localhost:9001), navigate to the `warehouse` bucket to see:
- `metadata/` — Table metadata JSON and Avro manifests
- `data/` — Parquet data files organized by partitions

## Learn More

- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [Iceberg Table Spec](https://iceberg.apache.org/spec/)
- [Flink + Iceberg Integration](https://iceberg.apache.org/docs/latest/flink/)
- [Time Travel in Iceberg](https://iceberg.apache.org/docs/latest/spark-queries/#time-travel)
- [Iceberg REST Catalog](https://iceberg.apache.org/docs/latest/rest-catalog/)
- [DuckDB Iceberg Extension](https://duckdb.org/docs/extensions/iceberg.html)

---

[← MinIO](1-06-minio.md) | [Index](../README.md) | [DynamoDB →](1-08-dynamodb.md)

