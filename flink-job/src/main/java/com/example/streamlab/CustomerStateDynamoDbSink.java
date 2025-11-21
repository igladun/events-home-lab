package com.example.streamlab;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClientBuilder;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

/**
 * Simple DynamoDB sink that upserts per-customer totals into a table.
 *
 * Intended for use with DynamoDB Local or LocalStack via DYNAMODB_ENDPOINT.
 */
public class CustomerStateDynamoDbSink extends RichSinkFunction<Tuple2<String, Double>> {

    private final String tableName;
    private transient DynamoDbClient client;

    public CustomerStateDynamoDbSink(String tableName) {
        this.tableName = tableName;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        String region = System.getenv().getOrDefault("AWS_REGION", "eu-west-1");
        String endpoint = System.getenv("DYNAMODB_ENDPOINT");

        DynamoDbClientBuilder builder = DynamoDbClient.builder()
                .region(Region.of(region));

        if (endpoint != null && !endpoint.isEmpty()) {
            builder = builder.endpointOverride(URI.create(endpoint));
        }

        this.client = builder.build();
    }

    @Override
    public void invoke(Tuple2<String, Double> value, Context context) {
        if (client == null) {
            return;
        }

        String customerId = value.f0;
        double totalAmountEur = value.f1;

        Map<String, AttributeValue> item = new HashMap<>();
        item.put("customer_id", AttributeValue.builder().s(customerId).build());
        item.put("total_amount_eur", AttributeValue.builder().n(Double.toString(totalAmountEur)).build());

        PutItemRequest request = PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .build();

        client.putItem(request);
    }

    @Override
    public void close() {
        if (client != null) {
            client.close();
        }
    }
}




