import json
import os
import random
import sys
import time
import uuid
from typing import Any, Dict

from confluent_kafka import Producer


def _millis_now() -> int:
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
    order_id = str(uuid.uuid4())
    customer_id = f"cust-{random.randint(1, 50)}"
    status = random.choice(["CREATED", "PAID", "SHIPPED", "CANCELLED"])
    currency = random.choice(["EUR", "USD"])
    amount = round(random.uniform(5.0, 500.0), 2)

    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "status": status,
        "currency": currency,
        "amount": amount,
        "event_time": _millis_now(),
    }


def _delivery_report(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed for record {msg.key()}: {err}", file=sys.stderr)
    else:
        print(
            f"Produced to {msg.topic()} [partition {msg.partition()}] at offset {msg.offset()}",
            flush=True,
        )


def main() -> None:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic = os.getenv("ORDERS_TOPIC", "orders.raw")

    print(
        f"Starting orders producer to topic '{topic}' on '{bootstrap_servers}'",
        flush=True,
    )

    producer_conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "python-orders-producer",
    }
    producer = Producer(producer_conf)

    try:
        while True:
            order = _create_order()
            payload = json.dumps(order)

            try:
                producer.produce(
                    topic=topic,
                    key=order["order_id"],
                    value=payload,
                    callback=_delivery_report,
                )
            except BufferError as exc:
                print(f"Local producer queue is full: {exc}", file=sys.stderr)

            # Serve delivery callbacks from previous produce() calls
            producer.poll(0)

            print(f"Sent order: {payload}", flush=True)
            time.sleep(5)
    except KeyboardInterrupt:
        print("Stopping orders producer...")
    finally:
        # Flush outstanding messages
        remaining = producer.flush(timeout=10.0)
        if remaining > 0:
            print(f"Warning: {remaining} message(s) may not have been delivered.")


if __name__ == "__main__":
    main()



