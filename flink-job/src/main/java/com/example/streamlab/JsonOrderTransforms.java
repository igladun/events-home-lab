package com.example.streamlab;

import org.apache.flink.api.java.tuple.Tuple2;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Helper functions for working with JSON-encoded orders.
 *
 * In a more advanced version, you can replace this with Avro
 * and Schema Registry-aware serializers/deserializers.
 */
public class JsonOrderTransforms {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static String enrichOrder(String rawJson) throws RuntimeException {
        try {
            ObjectNode node = (ObjectNode) MAPPER.readTree(rawJson);

            double amount = node.path("amount").asDouble(0.0);
            String currency = node.path("currency").asText("EUR");

            double rateToEur;
            switch (currency) {
                case "USD":
                    rateToEur = 0.9;
                    break;
                case "GBP":
                    rateToEur = 1.1;
                    break;
                default:
                    rateToEur = 1.0;
                    break;
            }

            double amountEur = amount * rateToEur;
            node.put("amount_eur", amountEur);

            long now = System.currentTimeMillis();
            node.put("ingest_time", now);

            return MAPPER.writeValueAsString(node);
        } catch (Exception e) {
            throw new RuntimeException("Failed to enrich order JSON: " + rawJson, e);
        }
    }

    public static Tuple2<String, Double> toCustomerAmount(String enrichedJson) throws RuntimeException {
        try {
            JsonNode node = MAPPER.readTree(enrichedJson);
            String customerId = node.path("customer_id").asText();
            double amountEur = node.path("amount_eur").asDouble(0.0);
            return Tuple2.of(customerId, amountEur);
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse enriched JSON: " + enrichedJson, e);
        }
    }
}




