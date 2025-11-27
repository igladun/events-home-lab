package com.example.streamlab;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Iceberg sink for writing enriched orders to MinIO via the REST catalog.
 * 
 * This class handles:
 * - Connecting to the Iceberg REST catalog
 * - Creating the analytics.orders_enriched table if it doesn't exist
 * - Converting JSON strings to Iceberg RowData format
 * - Writing data as Parquet files to MinIO
 */
public class IcebergOrdersSink {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Iceberg schema for the orders_enriched table
    public static final Schema ORDERS_SCHEMA = new Schema(
        Types.NestedField.required(1, "order_id", Types.StringType.get()),
        Types.NestedField.required(2, "customer_id", Types.StringType.get()),
        Types.NestedField.required(3, "status", Types.StringType.get()),
        Types.NestedField.required(4, "currency", Types.StringType.get()),
        Types.NestedField.required(5, "amount", Types.DoubleType.get()),
        Types.NestedField.required(6, "amount_eur", Types.DoubleType.get()),
        Types.NestedField.optional(7, "event_time", Types.TimestampType.withZone()),
        Types.NestedField.optional(8, "ingest_time", Types.TimestampType.withZone())
    );

    private static final String CATALOG_NAME = "streamlab_iceberg";
    private static final String DATABASE_NAME = "analytics";
    private static final String TABLE_NAME = "orders_enriched";

    /**
     * Attach an Iceberg sink to the given enriched orders stream.
     * 
     * @param enrichedStream The stream of enriched order JSON strings
     * @param catalogUri The Iceberg REST catalog URI (e.g., http://iceberg-rest:8181)
     * @param s3Endpoint The S3/MinIO endpoint (e.g., http://minio:9000)
     */
    public static void addSink(
            DataStream<String> enrichedStream,
            String catalogUri,
            String s3Endpoint) {

        // Configure Hadoop for S3/MinIO access
        Configuration hadoopConf = new Configuration();
        hadoopConf.set("fs.s3a.endpoint", s3Endpoint);
        hadoopConf.set("fs.s3a.access.key", System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "admin"));
        hadoopConf.set("fs.s3a.secret.key", System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "password"));
        hadoopConf.set("fs.s3a.path.style.access", "true");
        hadoopConf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");

        // REST catalog properties
        Map<String, String> catalogProperties = new HashMap<>();
        catalogProperties.put("type", "rest");
        catalogProperties.put("uri", catalogUri);
        catalogProperties.put("warehouse", "s3://warehouse/");
        catalogProperties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        catalogProperties.put("s3.endpoint", s3Endpoint);
        catalogProperties.put("s3.path-style-access", "true");
        catalogProperties.put("s3.access-key-id", System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "admin"));
        catalogProperties.put("s3.secret-access-key", System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "password"));

        // Create or get the table
        TableIdentifier tableId = TableIdentifier.of(Namespace.of(DATABASE_NAME), TABLE_NAME);
        
        try (RESTCatalog catalog = new RESTCatalog()) {
            catalog.setConf(hadoopConf);
            catalog.initialize(CATALOG_NAME, catalogProperties);

            // Create namespace if not exists
            if (!catalog.namespaceExists(Namespace.of(DATABASE_NAME))) {
                catalog.createNamespace(Namespace.of(DATABASE_NAME));
                System.out.println("Created Iceberg namespace: " + DATABASE_NAME);
            }

            // Create table if not exists
            if (!catalog.tableExists(tableId)) {
                catalog.createTable(tableId, ORDERS_SCHEMA);
                System.out.println("Created Iceberg table: " + tableId);
            }
        } catch (Exception e) {
            System.err.println("Warning: Could not initialize Iceberg catalog: " + e.getMessage());
            // Continue - the table might already exist
        }

        // Create catalog loader for the sink
        CatalogLoader catalogLoader = CatalogLoader.rest(
            CATALOG_NAME, 
            hadoopConf, 
            catalogProperties
        );

        // Create table loader
        TableLoader tableLoader = TableLoader.fromCatalog(catalogLoader, tableId);

        // Convert JSON strings to RowData and write to Iceberg
        DataStream<RowData> rowDataStream = enrichedStream
            .map(IcebergOrdersSink::jsonToRowData)
            .name("json-to-rowdata");

        // Attach Iceberg sink
        FlinkSink.forRowData(rowDataStream)
            .tableLoader(tableLoader)
            .append();
    }

    /**
     * Convert an enriched order JSON string to Iceberg RowData format.
     */
    public static RowData jsonToRowData(String json) {
        try {
            JsonNode node = MAPPER.readTree(json);

            GenericRowData row = new GenericRowData(8);
            row.setField(0, StringData.fromString(node.path("order_id").asText()));
            row.setField(1, StringData.fromString(node.path("customer_id").asText()));
            row.setField(2, StringData.fromString(node.path("status").asText()));
            row.setField(3, StringData.fromString(node.path("currency").asText()));
            row.setField(4, node.path("amount").asDouble());
            row.setField(5, node.path("amount_eur").asDouble());

            // Handle timestamps (stored as epoch millis in JSON)
            long eventTime = node.path("event_time").asLong(System.currentTimeMillis());
            long ingestTime = node.path("ingest_time").asLong(System.currentTimeMillis());
            
            row.setField(6, TimestampData.fromInstant(Instant.ofEpochMilli(eventTime)));
            row.setField(7, TimestampData.fromInstant(Instant.ofEpochMilli(ingestTime)));

            return row;
        } catch (Exception e) {
            throw new RuntimeException("Failed to convert JSON to RowData: " + json, e);
        }
    }
}

