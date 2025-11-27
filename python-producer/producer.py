"""
Orders Producer with Avro Serialization and Schema Registry.

This producer demonstrates proper Schema Registry integration:
1. Connects to Schema Registry to register/fetch the schema
2. Serializes messages using Avro format with schema ID prefix
3. Sends binary Avro messages to Kafka

If the data doesn't match the schema, serialization fails BEFORE
the message reaches Kafka — this is the "fail-fast" benefit.
"""

import os
import random
import sys
import time
import uuid
from typing import Any, Dict

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
)


# Avro schema matching schemas/order_raw.avsc
ORDER_RAW_SCHEMA = """
{
  "type": "record",
  "name": "OrderRaw",
  "namespace": "com.example.streamlab",
  "fields": [
    { "name": "order_id", "type": "string" },
    { "name": "customer_id", "type": "string" },
    { "name": "status", "type": "string" },
    { "name": "currency", "type": "string" },
    { "name": "amount", "type": "double" },
    { "name": "event_time", "type": { "type": "long", "logicalType": "timestamp-millis" } }
  ]
}
"""


def _millis_now() -> int:
    """Return current time in milliseconds since epoch."""
    return int(time.time() * 1000)


def _create_order() -> Dict[str, Any]:
    """
    Create a dummy OrderRaw-compatible payload.

    Matches schemas/order_raw.avsc:
      - order_id: string
      - customer_id: string
      - status: string
      - currency: string
      - amount: double
      - event_time: long (timestamp-millis)
    """
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"cust-{random.randint(1, 50)}",
        "status": random.choice(["CREATED", "PAID", "SHIPPED", "CANCELLED"]),
        "currency": random.choice(["EUR", "USD"]),
        "amount": round(random.uniform(5.0, 500.0), 2),
        "event_time": _millis_now(),
    }


def _order_to_dict(order: Dict[str, Any], ctx: SerializationContext) -> Dict[str, Any]:
    """
    Convert order dict to a format suitable for Avro serialization.
    
    This function is called by AvroSerializer for each message.
    The `ctx` parameter provides serialization context (topic, field, headers).
    """
    # Our order dict is already in the correct format
    return order


def _delivery_report(err, msg) -> None:
    """Callback invoked once per message to indicate delivery result."""
    if err is not None:
        print(f"❌ Delivery failed: {err}", file=sys.stderr)
    else:
        print(
            f"✓ Produced to {msg.topic()} [partition {msg.partition()}] @ offset {msg.offset()}",
            flush=True,
        )


def main() -> None:
    # Configuration from environment
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    schema_registry_url = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8082")
    topic = os.getenv("ORDERS_TOPIC", "orders.raw")

    print(f"=" * 60, flush=True)
    print(f"Orders Producer (Avro + Schema Registry)", flush=True)
    print(f"=" * 60, flush=True)
    print(f"  Kafka:           {bootstrap_servers}", flush=True)
    print(f"  Schema Registry: {schema_registry_url}", flush=True)
    print(f"  Topic:           {topic}", flush=True)
    print(f"=" * 60, flush=True)

    # -------------------------------------------------------------------------
    # Step 1: Connect to Schema Registry
    # -------------------------------------------------------------------------
    # The Schema Registry client handles HTTP communication with the registry.
    # It's used by the AvroSerializer to register schemas and fetch schema IDs.
    schema_registry_conf = {"url": schema_registry_url}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    print(f"Connected to Schema Registry at {schema_registry_url}", flush=True)

    # -------------------------------------------------------------------------
    # Step 2: Create Avro Serializer
    # -------------------------------------------------------------------------
    # The AvroSerializer:
    # - Registers the schema with Schema Registry (if not already registered)
    # - Gets back a schema ID
    # - Serializes each message as: [magic byte] + [4-byte schema ID] + [Avro binary]
    #
    # If data doesn't match the schema, serialization fails HERE (not at Kafka).
    avro_serializer = AvroSerializer(
        schema_registry_client,
        ORDER_RAW_SCHEMA,
        to_dict=_order_to_dict,
    )

    print(f"Avro serializer initialized with OrderRaw schema", flush=True)

    # -------------------------------------------------------------------------
    # Step 3: Create Kafka Producer
    # -------------------------------------------------------------------------
    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "python-orders-producer-avro",
    }
    producer = Producer(producer_conf)

    print(f"Kafka producer connected to {bootstrap_servers}", flush=True)
    print(f"Starting to produce orders...\n", flush=True)

    # -------------------------------------------------------------------------
    # Step 4: Produce Messages
    # -------------------------------------------------------------------------
    try:
        while True:
            order = _create_order()

            # Serialize using Avro + Schema Registry
            # This is where schema validation happens!
            serialization_context = SerializationContext(topic, MessageField.VALUE)
            
            try:
                # The serializer:
                # 1. Validates the data against the Avro schema
                # 2. Looks up (or registers) the schema ID from Schema Registry
                # 3. Returns bytes: [0x00] + [schema_id as 4 bytes] + [avro binary]
                value_bytes = avro_serializer(order, serialization_context)
            except Exception as e:
                # Schema validation failed — message will NOT be sent to Kafka
                print(f"❌ Serialization failed (bad data): {e}", file=sys.stderr)
                continue

            # Send the serialized bytes to Kafka
            try:
                producer.produce(
                    topic=topic,
                    key=order["order_id"].encode("utf-8"),
                    value=value_bytes,
                    callback=_delivery_report,
                )
            except BufferError as exc:
                print(f"⚠️  Local producer queue full: {exc}", file=sys.stderr)

            # Serve delivery callbacks
            producer.poll(0)

            # Log what we sent
            print(
                f"Sent: order_id={order['order_id'][:8]}... "
                f"customer={order['customer_id']} "
                f"status={order['status']} "
                f"amount={order['amount']:.2f} {order['currency']}",
                flush=True,
            )

            time.sleep(5)

    except KeyboardInterrupt:
        print("\nStopping orders producer...")
    finally:
        remaining = producer.flush(timeout=10.0)
        if remaining > 0:
            print(f"⚠️  {remaining} message(s) may not have been delivered.")


if __name__ == "__main__":
    main()
