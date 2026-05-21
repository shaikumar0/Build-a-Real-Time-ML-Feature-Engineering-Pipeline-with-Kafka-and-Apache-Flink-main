"""Producer configuration loaded from environment variables."""

import os


class Settings:
    """Reads all producer settings from environment variables at instantiation time."""

    def __init__(self) -> None:
        # Kafka connection
        self.kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        self.user_events_topic = os.getenv("USER_EVENTS_TOPIC", "user-events")
        self.content_metadata_topic = os.getenv("CONTENT_METADATA_TOPIC", "content-metadata")
        self.feature_store_topic = os.getenv("FEATURE_STORE_TOPIC", "feature-store")

        # Producer behaviour
        self.events_per_tick = int(os.getenv("PRODUCER_EVENTS_PER_TICK", "12"))
        self.tick_interval_seconds = float(os.getenv("PRODUCER_TICK_INTERVAL_SECONDS", "1.0"))
        self.acceleration_factor = int(os.getenv("PRODUCER_ACCELERATION_FACTOR", "60"))
        self.late_event_ratio = float(os.getenv("PRODUCER_LATE_EVENT_RATIO", "0.05"))
        self.random_seed = int(os.getenv("PRODUCER_RANDOM_SEED", "42"))
