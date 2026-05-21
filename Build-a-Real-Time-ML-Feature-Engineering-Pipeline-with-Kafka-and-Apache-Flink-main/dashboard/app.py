"""Streamlit dashboard for real-time ML feature monitoring."""

from __future__ import annotations

import json
import os
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone

import requests
import streamlit as st
from confluent_kafka import Consumer
from streamlit_autorefresh import st_autorefresh


def parse_iso8601_utc(value: str) -> datetime | None:
    """Parse an ISO-8601 timestamp string, returning None on failure."""
    if not value:
        return None
    try:
        normalized = value.replace("Z", "+00:00")
        return datetime.fromisoformat(normalized).astimezone(timezone.utc)
    except ValueError:
        return None


class FeatureCache:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entity_features: dict[str, dict[str, dict]] = defaultdict(dict)
        self._latest_feature_updates: dict[str, datetime] = {}
        self._last_message_time: datetime | None = None

    def upsert(self, message: dict) -> None:
        entity_id = message.get("entity_id")
        feature_name = message.get("feature_name")
        computed_at = parse_iso8601_utc(message.get("computed_at", ""))

        if not entity_id or not feature_name:
            return

        with self._lock:
            self._entity_features[entity_id][feature_name] = message
            if computed_at is not None:
                self._latest_feature_updates[feature_name] = computed_at
                self._last_message_time = computed_at

    def get_entity_features(self, entity_id: str) -> dict[str, dict]:
        with self._lock:
            return dict(self._entity_features.get(entity_id, {}))

    def get_freshness_seconds(self, feature_name: str) -> int | None:
        with self._lock:
            updated_at = self._latest_feature_updates.get(feature_name)
        if not updated_at:
            return None
        return max(0, int((datetime.now(tz=timezone.utc) - updated_at).total_seconds()))

    def get_last_message_time(self) -> datetime | None:
        with self._lock:
            return self._last_message_time


class FlinkMetricsClient:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")

    def _running_job_id(self) -> str | None:
        try:
            response = requests.get(f"{self.base_url}/jobs/overview", timeout=3)
            response.raise_for_status()
            payload = response.json()
            for job in payload.get("jobs", []):
                if job.get("state") == "RUNNING":
                    return job.get("jid")
        except requests.RequestException:
            return None
        return None

    def fetch_metrics(self) -> dict[str, float | None]:
        job_id = self._running_job_id()
        if not job_id:
            return {"late_events_dropped": None, "watermark_lag_seconds": None}

        try:
            vertices_resp = requests.get(f"{self.base_url}/jobs/{job_id}", timeout=3)
            vertices_resp.raise_for_status()
            vertices = vertices_resp.json().get("vertices", [])
        except requests.RequestException:
            return {"late_events_dropped": None, "watermark_lag_seconds": None}

        late_events_dropped = 0.0
        max_input_watermark = None

        for vertex in vertices:
            vertex_id = vertex.get("id")
            if not vertex_id:
                continue

            try:
                metrics_resp = requests.get(
                    f"{self.base_url}/jobs/{job_id}/vertices/{vertex_id}/metrics",
                    params={"get": "numLateRecordsDropped,currentInputWatermark,currentOutputWatermark"},
                    timeout=3,
                )
                metrics_resp.raise_for_status()
                metrics = metrics_resp.json()
            except requests.RequestException:
                continue

            metric_map = {item.get("id"): item.get("value") for item in metrics}

            late_value = metric_map.get("numLateRecordsDropped")
            if late_value is not None:
                try:
                    late_events_dropped += float(late_value)
                except ValueError:
                    pass

            watermark_value = metric_map.get("currentInputWatermark") or metric_map.get("currentOutputWatermark")
            if watermark_value is not None:
                try:
                    watermark_epoch_ms = int(float(watermark_value))
                    is_valid = watermark_epoch_ms > 0
                    is_newer = max_input_watermark is None or watermark_epoch_ms > max_input_watermark
                    if is_valid and is_newer:
                        max_input_watermark = watermark_epoch_ms
                except ValueError:
                    pass

        watermark_lag_seconds = None
        if max_input_watermark is not None:
            now_ms = int(time.time() * 1000)
            watermark_lag_seconds = max(0.0, (now_ms - max_input_watermark) / 1000.0)

        return {
            "late_events_dropped": late_events_dropped,
            "watermark_lag_seconds": watermark_lag_seconds,
        }


class KafkaFeatureConsumer(threading.Thread):
    def __init__(self, bootstrap_servers: str, topic: str, cache: FeatureCache) -> None:
        super().__init__(daemon=True)
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.cache = cache

    def run(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": "dashboard-feature-consumer",
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
        consumer.subscribe([self.topic])

        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                continue
            try:
                payload = json.loads(message.value().decode("utf-8"))
                self.cache.upsert(payload)
            except Exception:
                continue


@st.cache_resource
def bootstrap_runtime() -> dict[str, object]:
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    feature_store_topic = os.getenv("FEATURE_STORE_TOPIC", "feature-store")
    flink_rest_url = os.getenv("FLINK_REST_URL", "http://flink-jobmanager:8081")

    cache = FeatureCache()
    consumer = KafkaFeatureConsumer(kafka_bootstrap, feature_store_topic, cache)
    consumer.start()

    metrics_client = FlinkMetricsClient(flink_rest_url)

    return {"cache": cache, "metrics_client": metrics_client}


def format_freshness(seconds: int | None) -> str:
    if seconds is None:
        return "n/a"
    if seconds < 60:
        return f"{seconds}s"
    return f"{seconds // 60}m {seconds % 60}s"


def main() -> None:
    st.set_page_config(page_title="Real-Time ML Feature Dashboard", layout="wide")
    st.title("Real-Time ML Feature Store Monitor")

    refresh_ms = int(os.getenv("DASHBOARD_REFRESH_MS", "2000"))
    default_entity = os.getenv("DASHBOARD_DEFAULT_ENTITY_ID", "user_001")

    st_autorefresh(interval=refresh_ms, key="dashboard_refresh")

    runtime = bootstrap_runtime()
    cache: FeatureCache = runtime["cache"]
    metrics_client: FlinkMetricsClient = runtime["metrics_client"]

    metrics = metrics_client.fetch_metrics()

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Freshness: click_rate", format_freshness(cache.get_freshness_seconds("click_rate")))
    col2.metric("Freshness: engagement_rate", format_freshness(cache.get_freshness_seconds("engagement_rate")))

    late_dropped = metrics.get("late_events_dropped")
    col3.metric("Late Events Dropped", "n/a" if late_dropped is None else int(late_dropped))

    watermark_lag = metrics.get("watermark_lag_seconds")
    col4.metric(
        "Current Watermark Lag",
        "n/a" if watermark_lag is None else f"{watermark_lag:.1f}s",
    )

    st.divider()

    entity_id = st.text_input("Entity ID (user_id or content_id)", value=default_entity)
    entity_features = cache.get_entity_features(entity_id)

    if not entity_features:
        st.info("No features available yet for this entity. Wait for pipeline updates or try another ID.")
    else:
        rows = []
        for feature_name, payload in sorted(entity_features.items()):
            computed_at = payload.get("computed_at")
            parsed = parse_iso8601_utc(computed_at) if computed_at else None
            freshness = None
            if parsed:
                freshness = int((datetime.now(tz=timezone.utc) - parsed).total_seconds())
            rows.append(
                {
                    "feature_name": feature_name,
                    "feature_value": payload.get("feature_value"),
                    "computed_at": computed_at,
                    "freshness_seconds": freshness,
                }
            )

        st.subheader(f"Latest features for {entity_id}")
        st.dataframe(rows, use_container_width=True)

    last_seen = cache.get_last_message_time()
    if last_seen:
        st.caption(f"Last feature update observed at {last_seen.isoformat().replace('+00:00', 'Z')}")


if __name__ == "__main__":
    main()
