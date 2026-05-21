"""Entry-point: publishes content metadata then streams simulated user events."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

from config import Settings
from kafka_client import JsonProducer, KafkaBootstrap
from simulator import UserBehaviorSimulator, to_iso8601_utc


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/health":
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"ok"}')

    def log_message(self, fmt, *args):
        return


def start_health_server() -> None:
    server = HTTPServer(("0.0.0.0", 8082), HealthHandler)
    server.serve_forever()


def main() -> None:
    settings = Settings()

    bootstrap = KafkaBootstrap(settings.kafka_bootstrap_servers)
    bootstrap.wait_for_broker()
    bootstrap.create_topics(
        settings.user_events_topic,
        settings.content_metadata_topic,
        settings.feature_store_topic,
    )

    producer = JsonProducer(settings.kafka_bootstrap_servers)
    simulator = UserBehaviorSimulator(
        seed=settings.random_seed,
        late_event_ratio=settings.late_event_ratio,
    )

    metadata_messages = simulator.get_metadata_messages()
    for metadata in metadata_messages:
        producer.produce(
            topic=settings.content_metadata_topic,
            key=metadata["content_id"],
            value=metadata,
        )
    producer.flush()

    print(f"Published metadata for {len(metadata_messages)} content items.")

    health_thread = threading.Thread(target=start_health_server, daemon=True)
    health_thread.start()

    simulated_clock = datetime.now(tz=timezone.utc)
    last_real_tick = time.time()

    while True:
        now = time.time()
        elapsed_real = now - last_real_tick
        last_real_tick = now

        simulated_advance = timedelta(seconds=elapsed_real * settings.acceleration_factor)
        simulated_clock += simulated_advance

        produced_events = 0
        late_events = 0
        current_tick_timestamp = to_iso8601_utc(simulated_clock)

        for _ in range(settings.events_per_tick):
            event = simulator.generate_event(simulated_clock)
            event_payload = {
                "user_id": event.user_id,
                "content_id": event.content_id,
                "event_type": event.event_type,
                "dwell_time_ms": event.dwell_time_ms,
                "timestamp": event.timestamp,
            }

            producer.produce(
                topic=settings.user_events_topic,
                key=event.user_id,
                value=event_payload,
            )
            produced_events += 1
            if event.timestamp != current_tick_timestamp:
                late_events += 1

        producer.flush(2.0)
        print(
            json.dumps(
                {
                    "simulated_clock": current_tick_timestamp,
                    "produced_events": produced_events,
                    "late_events_in_batch": late_events,
                }
            )
        )

        time.sleep(settings.tick_interval_seconds)


if __name__ == "__main__":
    main()
