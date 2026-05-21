"""Kafka bootstrap helpers and a thin JSON producer wrapper."""

import json
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


class KafkaBootstrap:
    """Waits for the Kafka broker and creates required topics."""

    def __init__(self, bootstrap_servers: str) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    def wait_for_broker(self, timeout_seconds: int = 90) -> None:
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            try:
                metadata = self.admin.list_topics(timeout=5)
                if metadata.brokers:
                    return
            except Exception:
                pass
            time.sleep(2)
        raise RuntimeError("Kafka broker did not become ready in time.")

    def create_topics(
        self,
        user_events_topic: str,
        metadata_topic: str,
        feature_store_topic: str,
    ) -> None:
        compact_config = {"cleanup.policy": "compact"}
        topics = [
            NewTopic(user_events_topic, num_partitions=3, replication_factor=1),
            NewTopic(metadata_topic, num_partitions=1, replication_factor=1, config=compact_config),
            NewTopic(feature_store_topic, num_partitions=1, replication_factor=1, config=compact_config),
        ]

        futures = self.admin.create_topics(topics, request_timeout=20)
        for topic_name, future in futures.items():
            try:
                future.result()
                print(f"Created topic: {topic_name}")
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" in str(exc):
                    print(f"Topic already exists: {topic_name}")
                else:
                    raise


class JsonProducer:
    """Produces JSON-serialised messages to Kafka."""

    def __init__(self, bootstrap_servers: str) -> None:
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 5,
            }
        )

    def produce(self, topic: str, key: str, value: dict) -> None:
        self.producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=json.dumps(value).encode("utf-8"),
        )

    def flush(self, timeout: float = 10.0) -> None:
        self.producer.flush(timeout)
