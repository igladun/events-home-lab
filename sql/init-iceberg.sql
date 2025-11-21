-- Run this with the Flink SQL client inside the Flink cluster.

CREATE CATALOG streamlab_iceberg WITH (
  'type' = 'iceberg',
  'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
  'uri' = 'http://iceberg-rest:8181',
  'warehouse' = 's3://warehouse/',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO'
);

USE CATALOG streamlab_iceberg;

CREATE DATABASE IF NOT EXISTS analytics;

USE analytics;

CREATE TABLE IF NOT EXISTS orders_enriched (
  order_id STRING,
  customer_id STRING,
  status STRING,
  currency STRING,
  amount DOUBLE,
  amount_eur DOUBLE,
  event_time TIMESTAMP_LTZ(3),
  ingest_time TIMESTAMP_LTZ(3)
) PARTITIONED BY (customer_id);




