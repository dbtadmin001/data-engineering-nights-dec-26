"""Run with FLIGHT_KAFKA_INTEGRATION=1 and a broker at localhost:19092."""

from __future__ import annotations

import os
import uuid

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("FLIGHT_KAFKA_INTEGRATION") != "1",
    reason="set FLIGHT_KAFKA_INTEGRATION=1 after starting the flight-integration Docker profile",
)


def test_simulator_event_can_be_published_and_consumed():
    from confluent_kafka import Consumer

    from projects.flight_ops_intelligence.modules.canonical import CanonicalFlightEvent
    from projects.flight_ops_intelligence.modules.kafka_publisher import KafkaPublisher
    from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector
    from projects.flight_ops_intelligence.modules.simulator import FlightSimulator

    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic = os.getenv("KAFKA_RAW_TOPIC", "aviation.aircraft.raw")
    publisher = KafkaPublisher(broker, topic)
    state = next(FlightSimulator(7, 1, (-1, 30, 1, 34), 0, 0, 100).states())
    event = map_state_vector(state, source="simulator")
    publisher.publish(event)
    assert publisher.close() == 0

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"flight-integration-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    try:
        message = consumer.poll(20)
        assert message is not None
        assert message.error() is None
        restored = CanonicalFlightEvent.from_json(message.value())
        assert restored.event_id == event.event_id
        assert message.key().decode() == event.aircraft_id
    finally:
        consumer.close()
