"""Batch baseline for comparing streaming features against offline computation."""

import argparse
import itertools
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone


def parse_iso8601(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def load_events(path: str) -> list[dict]:
    events = []
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            events.append(json.loads(line))
    return events


def floor_to_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def floor_to_slide(dt: datetime, slide_minutes: int = 5) -> datetime:
    minute_bucket = (dt.minute // slide_minutes) * slide_minutes
    return dt.replace(minute=minute_bucket, second=0, microsecond=0)


def compute_user_features(events: list[dict]) -> dict:
    buckets = defaultdict(lambda: {"total": 0, "clicks": 0, "dwell_sum": 0.0})
    for event in events:
        ts = parse_iso8601(event["timestamp"])
        key = (event["user_id"], floor_to_hour(ts))
        buckets[key]["total"] += 1
        buckets[key]["clicks"] += 1 if event["event_type"] == "click" else 0
        buckets[key]["dwell_sum"] += float(event["dwell_time_ms"])

    output = {}
    for (user_id, window_start), agg in buckets.items():
        total = agg["total"]
        output[(user_id, window_start.isoformat())] = {
            "click_rate": (agg["clicks"] / total) if total else 0.0,
            "avg_dwell_time": (agg["dwell_sum"] / total) if total else 0.0,
        }
    return output


def compute_content_features(events: list[dict]) -> dict:
    # Approximate sliding-window batch baseline at 5-minute boundaries over 15 minutes.
    by_content = defaultdict(list)
    for event in events:
        by_content[event["content_id"]].append(event)

    output = {}
    for content_id, content_events in by_content.items():
        content_events.sort(key=lambda x: x["timestamp"])
        timestamps = [parse_iso8601(e["timestamp"]) for e in content_events]
        if not timestamps:
            continue
        cursor = floor_to_slide(min(timestamps))
        end = max(timestamps)
        while cursor <= end:
            window_start = cursor - timedelta(minutes=15)
            window_events = [e for e in content_events if window_start < parse_iso8601(e["timestamp"]) <= cursor]
            views = sum(1 for e in window_events if e["event_type"] == "view")
            interactions = sum(1 for e in window_events if e["event_type"] in {"like", "share"})
            output[(content_id, cursor.isoformat())] = {
                "engagement_rate": (interactions / views) if views else 0.0,
            }
            cursor += timedelta(minutes=5)
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description="Batch baseline for streaming feature comparison")
    parser.add_argument("--events-jsonl", required=True, help="Path to JSONL export of user-events topic")
    args = parser.parse_args()

    events = load_events(args.events_jsonl)
    user_features = compute_user_features(events)
    content_features = compute_content_features(events)

    print("== User features (sample) ==")
    for key, value in itertools.islice(user_features.items(), 10):
        print(key, value)

    print("== Content features (sample) ==")
    for key, value in itertools.islice(content_features.items(), 10):
        print(key, value)


if __name__ == "__main__":
    main()
