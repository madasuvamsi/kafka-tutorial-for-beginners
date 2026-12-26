import argparse
import json
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer


BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "orders"


def main(customer_id: str = "customer-42") -> None:
    event_id = uuid.uuid4().hex
    event = {
        "event_id": event_id,
        "event_type": "order_created",
        "order_id": f"order-{event_id[:8]}",
        "customer_id": customer_id,
        "amount": 25.50,
        "currency": "USD",
        "occurred_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    delivery_errors = []

    def report_delivery(error, message) -> None:
        if error is not None:
            delivery_errors.append(error)
            return
        key = message.key().decode("utf-8") if message.key() else None
        print(
            f"Delivered to {message.topic()}[{message.partition()}] "
            f"offset={message.offset()} key={key}"
        )

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "orders-producer",
        "enable.idempotence": True,
    })
    producer.produce(
        TOPIC,
        key=customer_id.encode("utf-8"),
        value=json.dumps(event, separators=(",", ":")).encode("utf-8"),
        callback=report_delivery,
    )

    remaining = producer.flush(10)
    if remaining:
        raise TimeoutError(f"{remaining} message(s) were not delivered before timeout")
    if delivery_errors:
        raise RuntimeError(f"Kafka delivery failed: {delivery_errors[0]}")

    print("Produced event:")
    print(json.dumps(event, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish an order event to Kafka.")
    parser.add_argument(
        "--customer-id",
        default="customer-42",
        help="message key used to select a partition (default: customer-42)",
    )
    args = parser.parse_args()
    main(customer_id=args.customer_id)
