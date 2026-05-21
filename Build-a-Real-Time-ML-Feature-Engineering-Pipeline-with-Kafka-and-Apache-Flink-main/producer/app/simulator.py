"""Simulates realistic user behaviour streams with configurable late events."""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

from models import ContentMetadata, UserEvent


def to_iso8601_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class UserBehaviorSimulator:
    """Generates synthetic user-interaction events with archetype-driven behaviour."""

    def __init__(self, seed: int, late_event_ratio: float) -> None:
        self.rng = random.Random(seed)
        self.late_event_ratio = late_event_ratio

        self.users = [f"user_{i:03d}" for i in range(1, 61)]
        self.creators = [f"creator_{i:03d}" for i in range(1, 21)]
        self.categories = ["sports", "technology", "finance", "movies", "news", "gaming"]

        self.archetypes = {
            "binge_watcher": {
                "event_probs": [("view", 0.50), ("click", 0.20), ("like", 0.20), ("share", 0.10)],
                "dwell_range": (12000, 90000),
                "preferred_categories": ["movies", "gaming"],
            },
            "news_scanner": {
                "event_probs": [("view", 0.60), ("click", 0.25), ("like", 0.10), ("share", 0.05)],
                "dwell_range": (1500, 12000),
                "preferred_categories": ["news", "finance", "technology"],
            },
            "deep_reader": {
                "event_probs": [("view", 0.40), ("click", 0.25), ("like", 0.25), ("share", 0.10)],
                "dwell_range": (10000, 180000),
                "preferred_categories": ["technology", "finance", "sports"],
            },
        }

        self.user_archetype: dict[str, str] = {
            user_id: self.rng.choice(list(self.archetypes.keys())) for user_id in self.users
        }
        self.content_pool = self._build_content_pool()

    def _build_content_pool(self) -> list[ContentMetadata]:
        now = datetime.now(tz=timezone.utc)
        content = []
        for idx in range(1, 91):
            category = self.categories[idx % len(self.categories)]
            creator_id = self.creators[idx % len(self.creators)]
            days_ago = self.rng.randint(1, 120)
            minutes_offset = self.rng.randint(0, 59)
            published_at = now - timedelta(days=days_ago, minutes=minutes_offset)
            content.append(
                ContentMetadata(
                    content_id=f"content_{idx:03d}",
                    category=category,
                    creator_id=creator_id,
                    publish_timestamp=to_iso8601_utc(published_at),
                )
            )
        return content

    def get_metadata_messages(self) -> list[dict]:
        return [
            {
                "content_id": item.content_id,
                "category": item.category,
                "creator_id": item.creator_id,
                "publish_timestamp": item.publish_timestamp,
            }
            for item in self.content_pool
        ]

    def _choose_event_type(self, archetype_name: str) -> str:
        p = self.rng.random()
        cumulative = 0.0
        for event_type, prob in self.archetypes[archetype_name]["event_probs"]:
            cumulative += prob
            if p <= cumulative:
                return event_type
        return "view"

    def _choose_content(self, archetype_name: str) -> tuple[str, str]:
        preferred = set(self.archetypes[archetype_name]["preferred_categories"])
        if self.rng.random() < 0.75:
            candidates = [item for item in self.content_pool if item.category in preferred]
        else:
            candidates = self.content_pool
        selected = self.rng.choice(candidates)
        return selected.content_id, selected.category

    def generate_event(self, simulated_time: datetime) -> UserEvent:
        user_id = self.rng.choice(self.users)
        archetype = self.user_archetype[user_id]
        content_id, _ = self._choose_content(archetype)

        event_type = self._choose_event_type(archetype)
        dwell_min, dwell_max = self.archetypes[archetype]["dwell_range"]
        dwell_time_ms = self.rng.randint(dwell_min, dwell_max)

        event_time = simulated_time
        if self.rng.random() < self.late_event_ratio:
            late_by_seconds = self.rng.randint(35, 90)
            event_time = simulated_time - timedelta(seconds=late_by_seconds)

        return UserEvent(
            user_id=user_id,
            content_id=content_id,
            event_type=event_type,
            dwell_time_ms=dwell_time_ms,
            timestamp=to_iso8601_utc(event_time),
        )
