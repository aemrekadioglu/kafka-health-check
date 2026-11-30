"""Creates topics and consumer lag on the local demo cluster so every check has something to find.

    python scripts/create_demo_scenarios.py --bootstrap-servers localhost:19092

Then stop a broker to see under-replicated partitions:

    docker compose -f docker/docker-compose.yml stop kafka-3
"""

from __future__ import annotations

import argparse

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = [
    # healthy
    NewTopic("orders", num_partitions=6, replication_factor=3),
    # no redundancy
    NewTopic("payments", num_partitions=3, replication_factor=1),
    # one broker restart blocks acks=all producers
    NewTopic("inventory", num_partitions=3, replication_factor=3,
             config={"min.insync.replicas": "3"}),
    # durability traded for availability
    NewTopic("clickstream", num_partitions=3, replication_factor=3,
             config={"unclean.leader.election.enable": "true"}),
]


def create_topics(bootstrap: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for name, future in admin.create_topics(TOPICS).items():
        try:
            future.result()
            print(f"created topic {name}")
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"topic {name} already exists")
            else:
                raise


def produce(bootstrap: str, topic: str, count: int) -> None:
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20})
    for i in range(count):
        while True:
            try:
                producer.produce(topic, key=str(i % 100), value=f"message-{i}")
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
    producer.flush()
    print(f"produced {count:,} messages to {topic}")


def consume(bootstrap: str, topic: str, group: str, count: int) -> None:
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    consumed, empty_polls = 0, 0
    while consumed < count and empty_polls < 5:
        batch = consumer.consume(num_messages=500, timeout=2)
        if not batch:
            empty_polls += 1
            continue
        consumed += sum(1 for m in batch if m.error() is None)
    if consumed:
        consumer.commit(asynchronous=False)
    consumer.close()
    print(f"group {group} consumed {consumed:,} messages from {topic} and stopped")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("-b", "--bootstrap-servers", default="localhost:19092")
    args = parser.parse_args()

    create_topics(args.bootstrap_servers)
    produce(args.bootstrap_servers, "orders", 60_000)
    # The group commits offsets and stops; new messages keep arriving, so lag builds up.
    consume(args.bootstrap_servers, "orders", "billing-service", 10_000)
    produce(args.bootstrap_servers, "orders", 60_000)


if __name__ == "__main__":
    main()
