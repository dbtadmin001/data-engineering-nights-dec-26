"""Opt-in Kafka/PyFlink conditional-enrichment routing test."""

from __future__ import annotations

import json
import os
import time
import uuid

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("FLIGHT_FLINK_RULE_INTEGRATION") != "1",
    reason="start flight-kafka and flight-flink-rule-gate, then opt in",
)


def _find(consumer, topic, event_id, timeout=30):
    consumer.subscribe([topic])
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is not None and message.error() is None:
            payload = json.loads(message.value())
            if payload.get("event_id") == event_id:
                return payload
    raise AssertionError(f"{event_id} not received from {topic}")


def test_mixed_altitudes_are_routed_with_explainable_metadata():
    from confluent_kafka import Consumer, Producer

    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    source_topic = os.getenv("KAFKA_UNIQUE_TOPIC", "aviation.aircraft.unique")
    required_topic = os.getenv("KAFKA_ENRICHMENT_REQUIRED_TOPIC", "aviation.aircraft.enrichment_required")
    not_required_topic = os.getenv(
        "KAFKA_ENRICHMENT_NOT_REQUIRED_TOPIC", "aviation.aircraft.enrichment_not_required"
    )
    marker = uuid.uuid4().hex
    events = [
        {"event_id": f"{marker}-low", "aircraft_id": "low", "altitude_feet": 4999.9, "on_ground": False},
        {"event_id": f"{marker}-equal", "aircraft_id": "equal", "altitude_feet": 5000, "on_ground": False},
        {"event_id": f"{marker}-high", "aircraft_id": "high", "altitude_feet": 35000, "on_ground": False},
        {"event_id": f"{marker}-ground", "aircraft_id": "ground", "altitude_feet": 100, "on_ground": True},
    ]
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    required_consumer = Consumer(
        {"bootstrap.servers": broker, "group.id": f"rule-required-{marker}", "auto.offset.reset": "latest"}
    )
    not_required_consumer = Consumer(
        {"bootstrap.servers": broker, "group.id": f"rule-not-required-{marker}", "auto.offset.reset": "latest"}
    )
    try:
        for event in events:
            producer.produce(source_topic, value=json.dumps(event).encode())
        producer.flush(10)
        low = _find(required_consumer, required_topic, f"{marker}-low")
        ground = _find(required_consumer, required_topic, f"{marker}-ground")
        equal = _find(not_required_consumer, not_required_topic, f"{marker}-equal")
        high = _find(not_required_consumer, not_required_topic, f"{marker}-high")
        assert low["rule_reason"] == "ALTITUDE_BELOW_THRESHOLD"
        assert ground["weather_enrichment_required"] is True
        assert equal["weather_enrichment_status"] == "NOT_REQUIRED"
        assert equal["rule_evaluation"]["comparison_operator"] == "<"
        assert high["rule_threshold_feet"] == 5000
    finally:
        producer.flush(5)
        required_consumer.close()
        not_required_consumer.close()
