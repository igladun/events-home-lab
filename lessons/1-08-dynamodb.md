# Track 1 – Lesson 8: Amazon DynamoDB (Local)

## What is it?

Amazon DynamoDB is a fully managed NoSQL key-value and document database designed for single-digit millisecond latency at any scale. **DynamoDB Local** is a downloadable version that runs on your machine, enabling development and testing without an AWS account.

DynamoDB excels at use cases requiring fast, predictable performance: session stores, user profiles, shopping carts, real-time leaderboards, and — as in this lab — per-customer state aggregations.

## Why do we use it?

DynamoDB serves a specific role in streaming architectures:

- **Low Latency**: Sub-millisecond reads/writes for serving layer queries
- **Key-Value Access**: Perfect for lookups by a known key (e.g., customer_id)
- **Serverless Scaling**: In production, handles any load without capacity planning
- **Local Testing**: DynamoDB Local provides the same API for development

In this lab, DynamoDB stores **real-time customer state** — aggregated order totals that update as events flow through Flink.

## Key Concepts

### Tables, Items, and Attributes
- **Table**: Collection of items (like a database table)
- **Item**: A single record (like a row), identified by its primary key
- **Attribute**: A name-value pair within an item (like a column)

```json
{
  "customer_id": "cust-42",       // Partition key
  "total_amount_eur": 1234.56,   // Attribute
  "last_updated": "2024-01-15"   // Attribute
}
```

### Primary Key
Every item must have a **primary key**. Two types:
- **Partition Key (Hash Key)**: Single attribute that uniquely identifies items
- **Composite Key**: Partition key + sort key for ordered data within partitions

This lab uses a simple partition key: `customer_id`.

### Partition Key (Hash Key)
The partition key determines which physical partition stores the item. DynamoDB hashes the key to distribute data evenly.

### Read/Write Operations

| Operation | Description |
|-----------|-------------|
| `PutItem` | Create or replace an item |
| `GetItem` | Retrieve an item by primary key |
| `UpdateItem` | Modify specific attributes |
| `DeleteItem` | Remove an item |
| `Query` | Find items with a specific partition key |
| `Scan` | Read all items (expensive, avoid in production) |

### Billing Modes
- **On-Demand (PAY_PER_REQUEST)**: Pay per request, auto-scales (used in this lab)
- **Provisioned**: Pre-allocate read/write capacity units

### DynamoDB Local
A local instance that emulates the DynamoDB API:
- No AWS account needed
- Data stored in-memory or SQLite
- Same API as production DynamoDB

## In This Project

Our DynamoDB Local setup (`docker-compose.yml`):

```yaml
dynamodb-local:
  image: amazon/dynamodb-local:latest
  ports:
    - "8000:8000"
  command: ["-jar", "DynamoDBLocal.jar", "-sharedDb", "-inMemory"]
```

**Table Schema:**

The `customer_state` table tracks per-customer order totals:

| Attribute | Type | Description |
|-----------|------|-------------|
| `customer_id` | String (PK) | Partition key |
| `total_amount_eur` | Number | Sum of order amounts in EUR |

Created by `scripts/create-dynamodb-table.sh`:
```bash
dynamodb create-table \
  --table-name customer_state \
  --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=customer_id,AttributeType=S \
  --key-schema AttributeName=customer_id,KeyType=HASH
```

**Flink Sink:**

The `CustomerStateDynamoDbSink` writes aggregated totals to DynamoDB:

```java
// Simplified from CustomerStateDynamoDbSink.java
@Override
public void invoke(Tuple2<String, Double> value, Context context) {
    Map<String, AttributeValue> item = new HashMap<>();
    item.put("customer_id", AttributeValue.builder().s(value.f0).build());
    item.put("total_amount_eur", AttributeValue.builder().n(value.f1.toString()).build());
    
    client.putItem(PutItemRequest.builder()
        .tableName("customer_state")
        .item(item)
        .build());
}
```

**Data Flow:**
```
Flink (2-min window aggregation) ──▶ DynamoDB (customer_state)
                                           │
                                           ▼
                                    Real-time queries
                                    (dashboard, API)
```

## Explore It

### DynamoDB Admin UI
Open [http://localhost:8001](http://localhost:8001) to browse tables and view stored data using dynamodb-admin.

This UI allows you to:
- View all tables
- Browse items in each table
- Create, edit, and delete items
- Run scans and queries

### AWS CLI

The scripts use the AWS CLI container, but you can also use a local AWS CLI:

```bash
# Set dummy credentials (required but ignored by DynamoDB Local)
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_REGION=us-east-1
```

List tables:
```bash
aws dynamodb list-tables --endpoint-url http://localhost:8000
```

Describe table:
```bash
aws dynamodb describe-table \
  --table-name customer_state \
  --endpoint-url http://localhost:8000
```

Scan all items (view data):
```bash
aws dynamodb scan \
  --table-name customer_state \
  --endpoint-url http://localhost:8000
```

Get a specific customer:
```bash
aws dynamodb get-item \
  --table-name customer_state \
  --key '{"customer_id": {"S": "cust-1"}}' \
  --endpoint-url http://localhost:8000
```

Put an item manually:
```bash
aws dynamodb put-item \
  --table-name customer_state \
  --item '{"customer_id": {"S": "test-customer"}, "total_amount_eur": {"N": "99.99"}}' \
  --endpoint-url http://localhost:8000
```

### Using Docker (No Local CLI)

Run AWS CLI via Docker:
```bash
docker run --rm \
  --network streamlab-network \
  -e AWS_REGION=us-east-1 \
  -e AWS_ACCESS_KEY_ID=test \
  -e AWS_SECRET_ACCESS_KEY=test \
  amazon/aws-cli \
  dynamodb scan \
    --table-name customer_state \
    --endpoint-url http://dynamodb-local:8000
```

## Learn More

- [Amazon DynamoDB Documentation](https://docs.aws.amazon.com/dynamodb/)
- [DynamoDB Local Documentation](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.html)
- [DynamoDB Data Modeling](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/best-practices.html)
- [AWS SDK for Java - DynamoDB](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/examples-dynamodb.html)

---

[← Iceberg](1-07-iceberg.md) | [Index](../README.md) | [Python Producer →](1-09-python-producer.md)

