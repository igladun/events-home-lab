package com.example.streamlab;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Flink DeserializationSchema that deserializes Avro messages using Schema Registry.
 * 
 * This schema:
 * 1. Connects to Schema Registry to fetch schemas by ID
 * 2. Deserializes Avro binary messages (with magic byte + schema ID prefix)
 * 3. Converts GenericRecord to JSON string for downstream processing
 * 
 * Wire format expected: [0x00] [4-byte schema ID] [Avro binary payload]
 */
public class AvroDeserializationSchema implements DeserializationSchema<String> {

    private static final long serialVersionUID = 1L;

    private final String schemaRegistryUrl;
    private transient KafkaAvroDeserializer deserializer;

    public AvroDeserializationSchema(String schemaRegistryUrl) {
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Override
    public void open(InitializationContext context) {
        // Initialize the deserializer with Schema Registry client
        SchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(
                schemaRegistryUrl,
                100  // cache capacity
        );

        Map<String, Object> config = new HashMap<>();
        config.put("schema.registry.url", schemaRegistryUrl);

        deserializer = new KafkaAvroDeserializer(schemaRegistryClient);
        deserializer.configure(config, false);  // false = not for keys
    }

    @Override
    public String deserialize(byte[] message) throws IOException {
        if (message == null) {
            return null;
        }

        try {
            // Deserialize Avro binary to GenericRecord
            GenericRecord record = (GenericRecord) deserializer.deserialize(null, message);

            if (record == null) {
                return null;
            }

            // Convert GenericRecord to JSON string
            // This allows downstream processing to continue using JSON-based transforms
            return genericRecordToJson(record);

        } catch (Exception e) {
            throw new IOException("Failed to deserialize Avro message", e);
        }
    }

    /**
     * Convert an Avro GenericRecord to a JSON string.
     * This is a simple conversion that handles the OrderRaw schema fields.
     */
    private String genericRecordToJson(GenericRecord record) {
        StringBuilder json = new StringBuilder("{");

        // Extract all fields from the record
        record.getSchema().getFields().forEach(field -> {
            String fieldName = field.name();
            Object value = record.get(fieldName);

            if (json.length() > 1) {
                json.append(",");
            }

            json.append("\"").append(fieldName).append("\":");

            if (value == null) {
                json.append("null");
            } else if (value instanceof CharSequence) {
                // String fields (Avro uses Utf8, not String)
                json.append("\"").append(value.toString().replace("\"", "\\\"")).append("\"");
            } else if (value instanceof Number) {
                json.append(value);
            } else {
                // Fallback for other types
                json.append("\"").append(value.toString()).append("\"");
            }
        });

        json.append("}");
        return json.toString();
    }

    @Override
    public boolean isEndOfStream(String nextElement) {
        return false;
    }

    @Override
    public TypeInformation<String> getProducedType() {
        return Types.STRING;
    }
}

