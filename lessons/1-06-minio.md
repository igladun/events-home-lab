# Track 1 – Lesson 6: MinIO

## What is it?

MinIO is a high-performance, S3-compatible object storage system. It provides the same API as Amazon S3, allowing you to develop and test locally using familiar S3 operations before deploying to AWS or other cloud providers.

Object storage differs from file systems — instead of directories and files, you have **buckets** containing **objects** identified by keys (paths).

## Why do we use it?

MinIO enables cloud-native development without cloud costs or dependencies:

- **S3 Compatibility**: Same APIs as AWS S3 — your code works locally and in production without changes
- **Local Development**: No AWS account needed; test data pipelines entirely on your laptop
- **Data Lake Foundation**: Stores raw and processed data for analytics (pairs well with Iceberg)
- **Cost Efficiency**: Free for development, avoids cloud egress charges during testing

## Key Concepts

### Buckets
A **bucket** is a top-level container for objects. Bucket names must be globally unique within your MinIO instance.

Example buckets:
- `warehouse` — Iceberg table data
- `raw-events` — Unprocessed event archives
- `checkpoints` — Flink checkpoint storage

### Objects
An **object** is a file stored in a bucket, identified by a key (path-like string).

Example:
- Bucket: `warehouse`
- Key: `orders/data/part-00001.parquet`
- Full path: `s3://warehouse/orders/data/part-00001.parquet`

### S3 API
MinIO implements the S3 API, so standard S3 tools and SDKs work out of the box:

| Operation | S3 API | Description |
|-----------|--------|-------------|
| Create bucket | `PUT /bucket-name` | Create a new bucket |
| Upload object | `PUT /bucket/key` | Store an object |
| Download object | `GET /bucket/key` | Retrieve an object |
| List objects | `GET /bucket?list-type=2` | List bucket contents |
| Delete object | `DELETE /bucket/key` | Remove an object |

### Path-Style vs Virtual-Hosted
S3 supports two URL styles:
- **Path-style**: `http://minio:9000/bucket/key` (used in this lab)
- **Virtual-hosted**: `http://bucket.minio:9000/key`

MinIO typically uses path-style for simplicity.

### Erasure Coding (Production)
In production deployments, MinIO uses **erasure coding** to provide data redundancy across multiple disks/nodes without full replication.

## In This Project

Our MinIO setup (`docker-compose.yml`):

```yaml
minio:
  image: minio/minio:RELEASE.2025-07-23T15-54-02Z
  ports:
    - "9002:9000"   # S3 API (using 9002 to avoid conflict with other services)
    - "9001:9001"   # Web Console
  environment:
    MINIO_ROOT_USER: admin
    MINIO_ROOT_PASSWORD: password
  command: server /data --console-address ":9001"
```

**Access Credentials:**
- Username: `admin`
- Password: `password`

**Purpose in the Lab:**
MinIO serves as the storage layer for Apache Iceberg tables. When Flink writes to Iceberg, the data files (Parquet) and metadata are stored in MinIO under the `warehouse` bucket.

```
s3://warehouse/
└── orders_enriched/
    ├── metadata/
    │   └── v1.metadata.json
    └── data/
        ├── part-00001.parquet
        └── part-00002.parquet
```

## Explore It

### MinIO Console (Web UI)
Open [http://localhost:9001](http://localhost:9001) and log in with `admin` / `password`.

From the console you can:
- Browse buckets and objects
- Upload/download files
- Create new buckets
- View storage metrics

### AWS CLI

Configure AWS CLI to use MinIO:
```bash
aws configure set aws_access_key_id admin
aws configure set aws_secret_access_key password
aws configure set default.region us-east-1
```

List buckets:
```bash
aws --endpoint-url http://localhost:9002 s3 ls
```

Create a bucket:
```bash
aws --endpoint-url http://localhost:9002 s3 mb s3://my-test-bucket
```

Upload a file:
```bash
echo "Hello MinIO" > test.txt
aws --endpoint-url http://localhost:9002 s3 cp test.txt s3://my-test-bucket/
```

List objects in a bucket:
```bash
aws --endpoint-url http://localhost:9002 s3 ls s3://warehouse/ --recursive
```

Download a file:
```bash
aws --endpoint-url http://localhost:9002 s3 cp s3://my-test-bucket/test.txt ./downloaded.txt
```

### mc (MinIO Client)

MinIO provides its own CLI tool:
```bash
# Configure alias
docker run --rm -it --network stream-network minio/mc alias set local http://minio:9000 admin password

# List buckets
docker run --rm -it --network stream-network minio/mc ls local/
```

## Learn More

- [MinIO Documentation](https://min.io/docs/minio/linux/index.html)
- [MinIO S3 API Reference](https://min.io/docs/minio/linux/reference/s3-api-reference.html)
- [AWS S3 API Documentation](https://docs.aws.amazon.com/AmazonS3/latest/API/Welcome.html)
- [Object Storage Concepts](https://min.io/product/overview)

---

[← Flink](1-05-flink.md) | [Index](../README.md) | [Iceberg →](1-07-iceberg.md)

