"""Immutable data models for content metadata and user interaction events."""

from dataclasses import dataclass


@dataclass(frozen=True)
class ContentMetadata:
    content_id: str
    category: str
    creator_id: str
    publish_timestamp: str


@dataclass(frozen=True)
class UserEvent:
    user_id: str
    content_id: str
    event_type: str
    dwell_time_ms: int
    timestamp: str
