# Build a Real-Time ML Feature Engineering Pipeline with Kafka and Apache Flink

---

## Overview

This project demonstrates an end-to-end streaming ML feature pipeline that:

1. **Produces** synthetic user-interaction events and content metadata into Kafka.
2. **Processes** them in real-time using Flink with event-time semantics, watermarking, and windowed aggregations.
3. **Writes** computed features to a compacted Kafka topic (acting as an online feature store).
4. **Visualizes** feature freshness, entity-level feature lookup, and pipeline health via a Streamlit dashboard.

---

## Architecture

```
┌─────────────┐     user-events      ┌─────────────────┐     feature-store     ┌─────────────┐
│             │ ──────────────────▶   │                 │ ──────────────────▶   │             │
│   Producer  │                       │   Apache Flink  │                       │  Dashboard  │
│  (Python)   │     content-metadata  │   (PyFlink)     │                       │ (Streamlit) │
│             │ ──────────────────▶   │                 │                       │             │
└─────────────┘                       └────────┬────────┘                       └──────┬──────┘
                                               │                                      │
                                               │  Flink REST API                      │
                                               │◀─────────────────────────────────────┘
                                               │  (metrics polling)
                                      ┌────────┴────────┐
                                      │  Apache Kafka   │
                                      │  (Confluent)    │
                                      └────────┬────────┘
                                               │
                                      ┌────────┴────────┐
                                      │   Zookeeper     │
                                      └─────────────────┘
```

### Services

| Service              | Container Name          | Description                                         | Port  |
|----------------------|-------------------------|-----------------------------------------------------|-------|
| `zookeeper`          | `rtml-zookeeper`        | Kafka dependency for broker coordination            | 2181  |
| `kafka`              | `rtml-kafka`            | Event bus and compacted feature-store backend        | 9092  |
| `flink-jobmanager`   | `rtml-flink-jobmanager` | Flink control plane (JobManager)                    | 8081  |
| `flink-taskmanager`  | `rtml-flink-taskmanager`| Flink worker node (TaskManager, 4 task slots)       | —     |
| `flink-submit`       | `rtml-flink-submit`     | Submits and keeps the PyFlink job active             | —     |
| `producer`           | `rtml-producer`         | Simulates user events and publishes content metadata | 8082  |
| `dashboard`          | `rtml-dashboard`        | Real-time feature and pipeline-health viewer         | 8501  |

### Data Flow

1. **Producer** emits synthetic user interactions to the `user-events` topic.
2. **Producer** publishes content lookup records to `content-metadata` (compacted).
3. **Flink** consumes both streams, applies event-time logic with a 30-second watermark, and computes windowed features.
4. **Flink** writes the latest feature values to `feature-store` (compacted).
5. **Dashboard** consumes `feature-store` for feature display and queries Flink REST API for operational metrics.

---

## Project Structure

```
Apache Flink/
├── .env.example
├── .gitignore
├── README.md
├── docker-compose.yml
├── submission.json
│
├── analysis/
│   └── batch_compare.py
│
├── dashboard/
│   ├── Dockerfile
│   ├── app.py
│   └── requirements.txt
│
├── flink/
│   ├── Dockerfile
│   └── jobs/
│       └── feature_pipeline.py
│
└── producer/
    ├── Dockerfile
    ├── requirements.txt
    └── app/
        ├── config.py
        ├── kafka_client.py
        ├── main.py
        ├── models.py
        └── simulator.py
```

---

## Prerequisites

Ensure the following are installed on your machine before setup:


| Requirement       | Minimum Version | Purpose                          |
|--------------------|-----------------|----------------------------------|
| **Docker**         | 20.10+          | Container runtime                |
| **Docker Compose** | 2.0+            | Multi-container orchestration    |
| **Git**            | 2.30+           | Version control                  |

### System Resources

- **RAM:** Minimum 6 GB allocated to Docker (8 GB recommended)
- **Disk:** ~3 GB for Docker images
- **CPU:** 4 cores recommended

---

## Setup & Installation

### Step 1 — Clone the Repository

```bash
git clone <repository-url>
cd "Apache Flink"
```

### Step 2 — Create the Environment File

Copy the provided template to create your `.env` file:

```bash
# Linux / macOS
cp .env.example .env

# Windows (PowerShell)
Copy-Item .env.example .env
```

### Step 3 — Review Configuration (Optional)

Open `.env` and adjust any values if needed (see the [Configuration](#configuration) section below). The defaults work out of the box.

### Step 4 — Build and Start All Services

```bash
docker-compose up --build -d
```

This command will:
1. Build custom Docker images for `flink`, `producer`, and `dashboard`.
2. Pull the Confluent Kafka and Zookeeper images.
3. Start all 7 services in the correct dependency order with health checks.

### Step 5 — Wait for Services to Become Healthy

```bash
docker-compose ps
```

Wait until all services show `healthy` status. This typically takes 1–3 minutes after initial startup.

---

## Configuration

All configuration is done through environment variables defined in the `.env` file. Below is a complete reference:

### General

| Variable                 | Default                          | Description                                      |
|--------------------------|----------------------------------|--------------------------------------------------|
| `COMPOSE_PROJECT_NAME`   | `rtml-feature-pipeline`          | Docker Compose project prefix for container names|

### Kafka

| Variable                    | Default          | Description                                |
|-----------------------------|------------------|--------------------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS`   | `kafka:29092`    | Internal Kafka broker address              |
| `USER_EVENTS_TOPIC`         | `user-events`    | Topic for user interaction events          |
| `CONTENT_METADATA_TOPIC`    | `content-metadata` | Compacted topic for content metadata     |
| `FEATURE_STORE_TOPIC`       | `feature-store`  | Compacted topic for computed features      |

### Producer Behavior

| Variable                           | Default | Description                                                       |
|------------------------------------|---------|-------------------------------------------------------------------|
| `PRODUCER_EVENTS_PER_TICK`         | `12`    | Number of events generated per tick cycle                         |
| `PRODUCER_TICK_INTERVAL_SECONDS`   | `1.0`   | Real-time interval (seconds) between ticks                        |
| `PRODUCER_ACCELERATION_FACTOR`     | `60`    | Simulated time speedup (60 = 1 real second → 1 simulated minute) |
| `PRODUCER_LATE_EVENT_RATIO`        | `0.05`  | Fraction of events intentionally emitted with delayed timestamps  |
| `PRODUCER_RANDOM_SEED`             | `42`    | Seed for reproducible event generation                            |

### Dashboard

| Variable                       | Default                            | Description                            |
|--------------------------------|------------------------------------|----------------------------------------|
| `DASHBOARD_DEFAULT_ENTITY_ID`  | `user_001`                         | Pre-filled entity ID on dashboard load |
| `DASHBOARD_REFRESH_MS`         | `2000`                             | Auto-refresh interval in milliseconds  |
| `FLINK_REST_URL`               | `http://flink-jobmanager:8081`     | Flink JobManager REST endpoint         |

---

## Running the Pipeline

### Start All Services

```bash
docker-compose up --build -d
```

### Start Individual Services

```bash
# Rebuild and restart only the dashboard
docker-compose up --build -d dashboard

# Rebuild and restart only the producer
docker-compose up --build -d producer
```

### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f producer
docker-compose logs -f dashboard
docker-compose logs -f flink-submit
```

### Restart a Service

```bash
docker-compose restart producer
```

---

## Verifying the System

### 1. Check Container Health

```bash
docker-compose ps
```

All 7 services should show `healthy`:

```
NAME                        STATUS
rtml-zookeeper              Up (healthy)
rtml-kafka                  Up (healthy)
rtml-flink-jobmanager       Up (healthy)
rtml-flink-taskmanager      Up (healthy)
rtml-flink-submit           Up (healthy)
rtml-producer               Up (healthy)
rtml-dashboard              Up (healthy)
```

### 2. Verify Kafka Topics

```bash
# List all topics
docker exec -it rtml-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe user-events topic (should have 3 partitions)
docker exec -it rtml-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic user-events

# Verify compaction on content-metadata
docker exec -it rtml-kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name content-metadata --describe

# Verify compaction on feature-store
docker exec -it rtml-kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name feature-store --describe
```

### 3. Verify Producer Output

```bash
docker-compose logs -f producer
```

You should see JSON log lines like:

```json
{"simulated_clock": "2026-04-04T12:30:00Z", "produced_events": 12, "late_events_in_batch": 1}
```

### 4. Verify Flink Job

Open the Flink Web UI at **http://localhost:8081** and confirm:
- There is one **RUNNING** job.
- The job graph shows source → aggregation → sink operators.
- Watermarks are advancing (check operator Watermarks tabs).

### 5. Verify Feature Output

```bash
docker exec -it rtml-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic feature-store \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | "
```

You should see messages like:

```
user_001:click_rate | {"entity_id":"user_001","feature_name":"click_rate","feature_value":0.35,"computed_at":"2026-04-04T12:00:00Z"}
```

### 6. Open the Dashboard

Navigate to **http://localhost:8501** in your browser.

---

## Dashboard Guide

The Streamlit dashboard provides real-time monitoring and feature inspection:

### Operational Metrics Bar (Top Row)

| Metric                    | Source                       | Description                                                       |
|---------------------------|------------------------------|-------------------------------------------------------------------|
| **Freshness: click_rate** | Kafka `feature-store` topic  | Seconds since the last `click_rate` update was received            |
| **Freshness: engagement_rate** | Kafka `feature-store` topic | Seconds since the last `engagement_rate` update was received      |
| **Late Events Dropped**   | Flink REST API (`numLateRecordsDropped`) | Cumulative count of events dropped due to late arrival |
| **Current Watermark Lag**  | Flink REST API (`currentInputWatermark`) | Difference between wall-clock time and the Flink watermark |

### Entity Feature Viewer

1. Enter an **Entity ID** (e.g., `user_001`, `content_015`) in the text input.
2. The table displays all computed features for that entity:
   - `feature_name` — Name of the computed feature
   - `feature_value` — Latest computed value
   - `computed_at` — Timestamp of computation
   - `freshness_seconds` — Age of the feature in seconds

### Auto-Refresh

The dashboard automatically refreshes every 2 seconds (configurable via `DASHBOARD_REFRESH_MS`).

### Test Entity IDs

Per `submission.json`, use these IDs for evaluation:
- **User:** `user_001`
- **Content:** `content_001`

---

## Kafka Topics & Schemas

### `user-events` — 3 Partitions

User interaction events produced by the simulator. Partitioned by `user_id`.

```json
{
  "user_id": "user_001",
  "content_id": "content_042",
  "event_type": "click",
  "dwell_time_ms": 15000,
  "timestamp": "2026-04-04T12:00:00Z"
}
```

| Field           | Type   | Description                                          |
|-----------------|--------|------------------------------------------------------|
| `user_id`       | string | Unique user identifier (`user_001` to `user_060`)    |
| `content_id`    | string | Content item interacted with (`content_001` to `content_090`) |
| `event_type`    | string | One of: `view`, `click`, `like`, `share`             |
| `dwell_time_ms` | int    | Time spent on content in milliseconds                |
| `timestamp`     | string | ISO 8601 UTC timestamp of the event                  |

### `content-metadata` — Compacted, Key = `content_id`

Lookup table for content attributes. Uses Kafka log compaction for latest-value semantics.

```json
{
  "content_id": "content_042",
  "category": "technology",
  "creator_id": "creator_005",
  "publish_timestamp": "2026-03-01T08:30:00Z"
}
```

| Field               | Type   | Description                                  |
|---------------------|--------|----------------------------------------------|
| `content_id`        | string | Unique content identifier (message key)      |
| `category`          | string | One of: `sports`, `technology`, `finance`, `movies`, `news`, `gaming` |
| `creator_id`        | string | Creator who published the content            |
| `publish_timestamp` | string | ISO 8601 UTC timestamp of content creation   |

### `feature-store` — Compacted, Key = `entity_id:feature_name`

Computed features written by Flink. Uses log compaction so only the latest value per key is retained.

```json
{
  "entity_id": "user_001",
  "feature_name": "click_rate",
  "feature_value": 0.35,
  "computed_at": "2026-04-04T12:00:00Z"
}
```

| Field               | Type   | Description                                  |
|---------------------|--------|----------------------------------------------|
| `entity_feature_key`| string | Composite key: `<entity_id>:<feature_name>` (message key) |
| `entity_id`         | string | User ID or Content ID                        |
| `feature_name`      | string | Name of the computed feature                 |
| `feature_value`     | double | Computed numeric value                       |
| `computed_at`       | string | ISO 8601 UTC timestamp of computation        |

---

## Features Computed by Flink

### 1. User Features — 1-Hour Tumbling Window

Windowed over `event_time` from the `user-events` stream.

| Feature          | Formula                                      | Description                          |
|------------------|----------------------------------------------|--------------------------------------|
| `click_rate`     | `count(click events) / count(all events)`    | Fraction of events that are clicks   |
| `avg_dwell_time` | `avg(dwell_time_ms)`                         | Mean dwell time across all events    |

### 2. Content Features — 15-Minute Sliding Window (5-Minute Slide)

Windowed over `event_time` using HOP (sliding) window.

| Feature           | Formula                                          | Description                              |
|-------------------|--------------------------------------------------|------------------------------------------|
| `engagement_rate` | `(likes + shares) / views`                       | Ratio of active engagement to views      |

### 3. Cross Features — Stream-Table Join + 1-Hour Tumbling Window

Joins `user-events` with `content-metadata` on `content_id`, then aggregates per user per category.

| Feature                               | Formula                      | Description                                              |
|---------------------------------------|------------------------------|----------------------------------------------------------|
| `category_affinity_score_<category>`  | `sum(event_count)`           | Per-user hourly interaction count for each content category |

---

## Late Event Handling & Watermarks

### Watermark Strategy

- **Bounded out-of-orderness:** 30 seconds
- Defined in Flink SQL: `WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND`

### Late Event Simulation

The producer intentionally generates **5% of events** with timestamps delayed by **35–90 seconds** (configurable via `PRODUCER_LATE_EVENT_RATIO`).

- Events delayed by **≤ 30 seconds** are incorporated before window finalization.
- Events delayed by **> 30 seconds** arrive after the watermark has advanced past their window and are **dropped** by Flink.

### Monitoring Late Events

- **Producer logs** — Each tick reports `late_events_in_batch` count.
- **Dashboard** — Displays `Late Events Dropped` via Flink's `numLateRecordsDropped` metric.
- **Dashboard** — Displays `Current Watermark Lag` via Flink's `currentInputWatermark` metric.

### Event-Time Processing Configuration

```
table.exec.source.idle-timeout: 10 s    # Mark idle partitions to avoid watermark stalls
execution.checkpointing.interval: 30s    # Checkpoint interval for fault tolerance
state.backend: hashmap                   # In-memory state backend
```

---

## Batch Baseline Comparison

A batch comparison script is provided to validate streaming features against offline computation.

### Step 1 — Export Events

```bash
docker exec -it rtml-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic user-events \
  --from-beginning \
  --timeout-ms 10000 > user-events.jsonl
```

### Step 2 — Run Batch Comparison

```bash
python analysis/batch_compare.py --events-jsonl user-events.jsonl
```

### Expected Output

```
== User features (sample) ==
('user_001', '2026-04-04T12:00:00+00:00') {'click_rate': 0.35, 'avg_dwell_time': 45000.0}

== Content features (sample) ==
('content_042', '2026-04-04T12:15:00+00:00') {'engagement_rate': 0.25}
```

For detailed divergence analysis, see [ANALYSIS.md](ANALYSIS.md).

---

## Useful Commands

### Kafka Operations

```bash
# List all topics
docker exec -it rtml-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Describe a topic
docker exec -it rtml-kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic user-events

# Check topic configs (compaction settings)
docker exec -it rtml-kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name feature-store --describe

# Consume feature-store with keys
docker exec -it rtml-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic feature-store \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | "

# Check consumer group lag
docker exec -it rtml-kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group flink-feature-pipeline
```

### Flink Operations

```bash
# List running jobs via REST API
curl http://localhost:8081/jobs/overview

# Check job details
curl http://localhost:8081/jobs/<job-id>

# View TaskManager metrics
curl http://localhost:8081/taskmanagers
```

### Docker Operations

```bash
# View all container statuses
docker-compose ps

# Follow logs for a specific service
docker-compose logs -f producer

# Restart a specific service
docker-compose restart dashboard

# Rebuild a specific service
docker-compose up --build -d dashboard

# Shell into a container
docker exec -it rtml-producer bash
```

---

## Technology Stack

| Component     | Technology                        | Version   |
|---------------|-----------------------------------|-----------|
| Event Bus     | Apache Kafka (Confluent)          | 7.6.1     |
| Coordination  | Apache Zookeeper (Confluent)      | 7.6.1     |
| Stream Processing | Apache Flink (PyFlink)        | 1.18.1    |
| Runtime       | Java 11 / Python 3.11            | —         |
| Dashboard     | Streamlit                         | 1.42.0    |
| Kafka Client  | confluent-kafka (Python)          | 2.6.1     |
| Containerization | Docker + Docker Compose        | —         |

---
