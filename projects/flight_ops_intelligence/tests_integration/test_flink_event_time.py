"""Opt-in Kafka/PyFlink event-time, duplicate, and restart verification."""

from __future__ import annotations

import json
import os
import subprocess
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("FLIGHT_FLINK_EVENT_TIME_INTEGRATION") != "1",
    reason="start flight-kafka and flight-flink-event-time, then opt in",
)


def _consumer(broker, group):
    from confluent_kafka import Consumer

    return Consumer({"bootstrap.servers": broker, "group.id": group, "auto.offset.reset": "latest"})


def _find(consumer, topic, predicate, timeout=30):
    consumer.subscribe([topic])
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is not None and message.error() is None:
            payload = json.loads(message.value())
            if predicate(payload):
                return payload
    raise AssertionError(f"matching event not received from {topic}")


def test_event_time_deduplication_and_checkpoint_recovery():
    from confluent_kafka import Producer

    from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector
    from projects.flight_ops_intelligence.modules.simulator import FlightSimulator

    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    valid_topic = os.getenv("KAFKA_VALID_TOPIC", "aviation.aircraft.valid")
    unique_topic = os.getenv("KAFKA_UNIQUE_TOPIC", "aviation.aircraft.unique")
    late_topic = os.getenv("KAFKA_LATE_TOPIC", "aviation.aircraft.late")
    duplicate_topic = os.getenv("KAFKA_DUPLICATE_TOPIC", "aviation.aircraft.duplicates")
    marker = uuid.uuid4().hex
    state = next(FlightSimulator(5, 1, (-1, 30, 1, 34), 0, 0, 100).states())
    event = map_state_vector(state, source="simulator").to_dict()
    event["event_id"] = marker
    event["event_time"] = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    unique_consumer = _consumer(broker, f"unique-test-{marker}")
    late_consumer = _consumer(broker, f"late-test-{marker}")
    duplicate_consumer = _consumer(broker, f"duplicate-test-{marker}")
    try:
        producer.produce(valid_topic, value=json.dumps(event).encode())
        producer.produce(valid_topic, value=json.dumps(event).encode())
        producer.flush(10)
        unique = _find(unique_consumer, unique_topic, lambda item: item.get("event_id") == marker)
        duplicate = _find(duplicate_consumer, duplicate_topic, lambda item: item.get("event_id") == marker)
        assert unique["temporal_metadata"]["classification"] in {"ON_TIME", "OUT_OF_ORDER_ACCEPTED"}
        assert duplicate["first_seen_at"] <= duplicate["duplicate_seen_at"]

        stale = dict(event)
        stale["event_id"] = f"{marker}-stale"
        stale["event_time"] = (datetime.now(UTC) - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
        producer.produce(valid_topic, value=json.dumps(stale).encode())
        producer.flush(10)
        late = _find(late_consumer, late_topic, lambda item: item.get("event", {}).get("event_id") == stale["event_id"])
        assert late["classification"] == "STALE"

        # Wait for a completed checkpoint, restart the service, and replay the
        # original event. Restored state must classify it as a duplicate.
        time.sleep(7)
        subprocess.run(
            ["docker", "compose", "restart", "flight-flink-event-time"],
            check=True,
            timeout=60,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        time.sleep(12)
        producer.produce(valid_topic, value=json.dumps(event).encode())
        producer.flush(10)
        restored_duplicate = _find(
            duplicate_consumer,
            duplicate_topic,
            lambda item: item.get("event_id") == marker and item["duplicate_seen_at"] > duplicate["duplicate_seen_at"],
            timeout=45,
        )
        assert restored_duplicate["event_id"] == marker
    finally:
        producer.flush(5)
        unique_consumer.close()
        late_consumer.close()
        duplicate_consumer.close()
