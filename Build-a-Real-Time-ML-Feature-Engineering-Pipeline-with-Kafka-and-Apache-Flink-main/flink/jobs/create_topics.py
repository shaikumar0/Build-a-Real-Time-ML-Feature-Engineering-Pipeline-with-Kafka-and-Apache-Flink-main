"""Pre-create Kafka topics required by the Flink feature pipeline."""

import os
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic


def create_topics() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    user_events_topic = os.getenv("USER_EVENTS_TOPIC", "user-events")
    metadata_topic = os.getenv("CONTENT_METADATA_TOPIC", "content-metadata")
    feature_store_topic = os.getenv("FEATURE_STORE_TOPIC", "feature-store")

    admin = AdminClient({"bootstrap.servers": bootstrap})

    # Wait for broker to be reachable
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            metadata = admin.list_topics(timeout=5)
            if metadata.brokers:
                print("Kafka broker is reachable.")
                break
        except Exception:
            pass
        time.sleep(2)
    else:
        print("ERROR: Kafka broker not reachable.", file=sys.stderr)
        sys.exit(1)

    topics = [
        NewTopic(user_events_topic, num_partitions=3, replication_factor=1),
        NewTopic(
            metadata_topic,
            num_partitions=1,
            replication_factor=1,
            config={"cleanup.policy": "compact"},
        ),
        NewTopic(
            feature_store_topic,
            num_partitions=1,
            replication_factor=1,
            config={"cleanup.policy": "compact"},
        ),
    ]

    futures = admin.create_topics(topics, request_timeout=20)
    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic_name}")
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                print(f"Topic already exists: {topic_name}")
            else:
                print(f"ERROR creating topic {topic_name}: {exc}", file=sys.stderr)
                sys.exit(1)

    print("All Kafka topics are ready.")


if __name__ == "__main__":
    create_topics()
