"""PyFlink streaming pipeline: computes real-time ML features from Kafka events."""

import logging
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

log = logging.getLogger(__name__)


def build_tenv() -> TableEnvironment:
    """Create a streaming TableEnvironment with sensible defaults."""
    settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(settings)

    t_env.get_config().set("parallelism.default", "1")
    t_env.get_config().set("table.local-time-zone", "UTC")
    t_env.get_config().set("table.exec.source.idle-timeout", "10 s")

    return t_env


def create_sources_and_sink(
    t_env: TableEnvironment,
    kafka_bootstrap: str,
    user_events_topic: str,
    metadata_topic: str,
    feature_store_topic: str,
) -> None:
    """Register Kafka source and sink tables."""
    t_env.execute_sql(
        f"""
        CREATE TABLE user_events (
          user_id STRING,
          content_id STRING,
          event_type STRING,
          dwell_time_ms BIGINT,
          `timestamp` STRING,
          event_time AS TO_TIMESTAMP(REPLACE(REPLACE(`timestamp`, 'T', ' '), 'Z', '')),
          WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{user_events_topic}',
          'properties.bootstrap.servers' = '{kafka_bootstrap}',
          'properties.group.id' = 'flink-feature-pipeline',
          'scan.startup.mode' = 'earliest-offset',
          'format' = 'json',
          'json.fail-on-missing-field' = 'false',
          'json.ignore-parse-errors' = 'false'
        )
        """
    )

    t_env.execute_sql(
        f"""
        CREATE TABLE content_metadata (
          content_id STRING,
          category STRING,
          creator_id STRING,
          publish_timestamp STRING,
          publish_time AS TO_TIMESTAMP(REPLACE(REPLACE(publish_timestamp, 'T', ' '), 'Z', '')),
          PRIMARY KEY (content_id) NOT ENFORCED
        ) WITH (
          'connector' = 'upsert-kafka',
          'topic' = '{metadata_topic}',
          'properties.bootstrap.servers' = '{kafka_bootstrap}',
          'key.format' = 'raw',
          'value.format' = 'json',
          'value.fields-include' = 'EXCEPT_KEY',
          'value.json.fail-on-missing-field' = 'false',
          'value.json.ignore-parse-errors' = 'false'
        )
        """
    )

    t_env.execute_sql(
        f"""
        CREATE TABLE feature_store (
          entity_feature_key STRING,
          entity_id STRING,
          feature_name STRING,
          feature_value DOUBLE,
          computed_at STRING,
          PRIMARY KEY (entity_feature_key) NOT ENFORCED
        ) WITH (
          'connector' = 'upsert-kafka',
          'topic' = '{feature_store_topic}',
          'properties.bootstrap.servers' = '{kafka_bootstrap}',
          'key.format' = 'raw',
          'value.format' = 'json',
          'value.fields-include' = 'EXCEPT_KEY',
          'value.json.fail-on-missing-field' = 'true',
          'value.json.ignore-parse-errors' = 'false'
        )
        """
    )


def register_views(t_env: TableEnvironment) -> None:
    """Create temporary views for windowed feature aggregations."""
    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW user_features_1h AS
        SELECT
            user_id,
            window_start,
            window_end,
            CAST(SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS DOUBLE)
              / CAST(COUNT(*) AS DOUBLE) AS click_rate,
            AVG(CAST(dwell_time_ms AS DOUBLE)) AS avg_dwell_time
        FROM TABLE(
            TUMBLE(TABLE user_events, DESCRIPTOR(event_time), INTERVAL '1' HOUR)
        )
        GROUP BY user_id, window_start, window_end
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW content_features_15m_5m AS
        SELECT
            content_id,
            window_start,
            window_end,
            CASE
              WHEN SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) = 0 THEN 0.0
              ELSE
                CAST(SUM(CASE WHEN event_type IN ('like', 'share') THEN 1 ELSE 0 END) AS DOUBLE)
                / CAST(SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS DOUBLE)
            END AS engagement_rate
        FROM TABLE(
            HOP(TABLE user_events, DESCRIPTOR(event_time), INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
        )
        GROUP BY content_id, window_start, window_end
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW user_content_counts_1h AS
        SELECT
            user_id,
            content_id,
            window_start,
            window_end,
            COUNT(*) AS event_count
        FROM TABLE(
            TUMBLE(TABLE user_events, DESCRIPTOR(event_time), INTERVAL '1' HOUR)
        )
        GROUP BY user_id, content_id, window_start, window_end
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW category_affinity_1h AS
        SELECT
            ucc.user_id,
            COALESCE(cm.category, 'unknown') AS category,
            ucc.window_start,
            ucc.window_end,
            CAST(SUM(ucc.event_count) AS DOUBLE) AS affinity_score
        FROM user_content_counts_1h AS ucc
        LEFT JOIN content_metadata AS cm
        ON ucc.content_id = cm.content_id
        GROUP BY ucc.user_id, COALESCE(cm.category, 'unknown'), ucc.window_start, ucc.window_end
        """
    )


def execute_pipeline(t_env: TableEnvironment) -> None:
    """Insert all computed features into the feature_store sink."""
    statement_set = t_env.create_statement_set()

    statement_set.add_insert_sql(
        """
        INSERT INTO feature_store
        SELECT
            CONCAT(user_id, ':', 'click_rate') AS entity_feature_key,
            user_id AS entity_id,
            'click_rate' AS feature_name,
            click_rate AS feature_value,
            DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_features_1h
        """
    )

    statement_set.add_insert_sql(
        """
        INSERT INTO feature_store
        SELECT
            CONCAT(user_id, ':', 'avg_dwell_time') AS entity_feature_key,
            user_id AS entity_id,
            'avg_dwell_time' AS feature_name,
            avg_dwell_time AS feature_value,
            DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_features_1h
        """
    )

    statement_set.add_insert_sql(
        """
        INSERT INTO feature_store
        SELECT
            CONCAT(content_id, ':', 'engagement_rate') AS entity_feature_key,
            content_id AS entity_id,
            'engagement_rate' AS feature_name,
            engagement_rate AS feature_value,
            DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM content_features_15m_5m
        """
    )

    statement_set.add_insert_sql(
        """
        INSERT INTO feature_store
        SELECT
            CONCAT(user_id, ':', CONCAT('category_affinity_score_', category)) AS entity_feature_key,
            user_id AS entity_id,
            CONCAT('category_affinity_score_', category) AS feature_name,
            affinity_score AS feature_value,
            DATE_FORMAT(CURRENT_TIMESTAMP, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM category_affinity_1h
        """
    )

    statement_set.execute()


def main() -> None:
    """Read config from env vars, build tables, register views, and run the pipeline."""
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    user_events_topic = os.getenv("USER_EVENTS_TOPIC", "user-events")
    metadata_topic = os.getenv("CONTENT_METADATA_TOPIC", "content-metadata")
    feature_store_topic = os.getenv("FEATURE_STORE_TOPIC", "feature-store")

    t_env = build_tenv()
    create_sources_and_sink(
        t_env,
        kafka_bootstrap,
        user_events_topic,
        metadata_topic,
        feature_store_topic,
    )
    register_views(t_env)

    log.info("Starting feature pipeline execution...")
    execute_pipeline(t_env)


if __name__ == "__main__":
    main()
