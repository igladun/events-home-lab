package com.example.streamlab;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;

import java.io.IOException;
import java.time.Duration;
import java.util.Properties;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;

/**
 * Flink job for processing orders:
 * - Reads Avro-encoded OrderRaw events from Kafka topic orders.raw
 * - Deserializes using Schema Registry to fetch the schema
 * - Enriches them with a derived EUR amount and ingest timestamp
 * - Writes enriched JSON to Kafka topic orders.enriched
 * - Writes enriched orders to Iceberg table on MinIO for analytics
 * - Aggregates per-customer totals and writes to DynamoDB
 */
public class OrdersJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092");
        String schemaRegistryUrl = System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://schema-registry:8082");
        String icebergCatalogUri = System.getenv().getOrDefault("ICEBERG_CATALOG_URI", "http://iceberg-rest:8181");
        String s3Endpoint = System.getenv().getOrDefault("S3_ENDPOINT", "http://minio:9000");

        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", bootstrapServers);
        kafkaProps.setProperty("group.id", "orders-job");

        // Use Avro deserializer with Schema Registry
        FlinkKafkaConsumer<String> source = new FlinkKafkaConsumer<>(
                "orders.raw",
                new AvroDeserializationSchema(schemaRegistryUrl),
                kafkaProps
        );
        source.setStartFromLatest();

        DataStream<String> rawStream = env
                .addSource(source)
                .name("orders-raw-source");

        DataStream<String> enrichedStream = rawStream
                .map(JsonOrderTransforms::enrichOrder)
                .name("enrich-orders");

        // Write to orders.enriched topic using the new KafkaSink API
        KafkaSink<String> sink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(bootstrapServers)
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema.builder()
                                        .setTopic("orders.enriched")
                                        .setValueSerializationSchema(new SimpleStringSchema())
                                        .build()
                        )
                        .build();

        enrichedStream
                .sinkTo(sink)
                .name("orders-enriched-sink");

        // Write enriched orders to Iceberg table on MinIO for analytics queries
        IcebergOrdersSink.addSink(enrichedStream, icebergCatalogUri, s3Endpoint);

        // Simple per-customer total as a placeholder for DynamoDB sink
        // Using processing-time windows (30 seconds for faster feedback)
        DataStream<Tuple2<String, Double>> customerTotals =
                enrichedStream
                        .map(JsonOrderTransforms::toCustomerAmount)
                        .keyBy(value -> value.f0)
                        .window(TumblingProcessingTimeWindows.of(Time.seconds(30)))
                        .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));

        // Upsert aggregated totals into DynamoDB Local / LocalStack
        customerTotals
                .addSink(new CustomerStateDynamoDbSink("customer_state"))
                .name("customer-totals-dynamodb");

        env.execute("StreamLab Orders Job");
    }
}


