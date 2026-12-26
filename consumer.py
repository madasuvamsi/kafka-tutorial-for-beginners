import argparse
import json

from confluent_kafka import Consumer, KafkaError, KafkaException


BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "orders"
GROUP_ID = "orders-demo"


def main(
    once: bool = False,
    group_id: str = GROUP_ID,
    consumer_name: str = "consumer",
) -> None:
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "client.id": consumer_name,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    last_assignment = None
    print(
        f"[{consumer_name}] listening to {TOPIC!r} as group {group_id!r}. "
        "Press Ctrl+C to stop."
    )

    try:
        while True:
            message = consumer.poll(1.0)
            assignment = tuple(sorted(
                partition.partition for partition in consumer.assignment()
            ))
            if assignment != last_assignment:
                print(f"[{consumer_name}] assigned partitions {list(assignment)}")
                last_assignment = assignment

            if message is None:
                continue
            if message.error() is not None:
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())

            raw_value = message.value()
            if raw_value is None:
                raise ValueError("Received a tombstone message with no event value")
            event = json.loads(raw_value.decode("utf-8"))
            if not isinstance(event, dict):
                raise ValueError("Expected the Kafka event to be a JSON object")

            key = message.key().decode("utf-8") if message.key() else None
            print(
                f"\n[{consumer_name}] consumed {message.topic()}[{message.partition()}] "
                f"offset={message.offset()} key={key}"
            )
            print(json.dumps(event, indent=2))

            consumer.commit(message=message, asynchronous=False)
            if once:
                break
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consume order events from Kafka.")
    parser.add_argument(
        "--once",
        action="store_true",
        help="exit after processing and committing one event",
    )
    parser.add_argument("--group-id", default=GROUP_ID, help="consumer group ID")
    parser.add_argument("--name", default="consumer", help="name shown in consumer logs")
    args = parser.parse_args()
    main(once=args.once, group_id=args.group_id, consumer_name=args.name)
