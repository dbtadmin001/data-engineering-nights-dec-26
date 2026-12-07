"""Real Kafka -> PyFlink -> valid/quarantine integration test.

Requires FLIGHT_FLINK_INTEGRATION=1, a Kafka-compatible broker, PyFlink, and
FLINK_KAFKA_CONNECTOR_JAR pointing to the matching connector JAR URI.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("FLIGHT_FLINK_INTEGRATION") != "1",
    reason="set FLIGHT_FLINK_INTEGRATION=1 with Kafka and the Flink Kafka connector available",
)


def _consume_one(consumer, topic: str, timeout_seconds: float = 30):
    consumer.subscribe([topic])
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is not None and message.error() is None:
            return json.loads(message.value())
    raise AssertionError(f"no record received from {topic}")


def test_raw_events_route_to_valid_and_quarantine_topics():
    from confluent_kafka import Consumer, Producer

    from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector
    from projects.flight_ops_intelligence.modules.simulator import FlightSimulator

    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    suffix = uuid.uuid4().hex[:8]
    raw_topic = f"test.aviation.aircraft.raw.{suffix}"
    valid_topic = f"test.aviation.aircraft.valid.{suffix}"
    invalid_topic = f"test.aviation.aircraft.invalid.{suffix}"
    environment = os.environ | {
        "FLIGHT_ENVIRONMENT": "test",
        "KAFKA_BOOTSTRAP_SERVERS": broker,
        "KAFKA_RAW_TOPIC": raw_topic,
        "KAFKA_VALID_TOPIC": valid_topic,
        "KAFKA_INVALID_TOPIC": invalid_topic,
        "FLINK_KAFKA_CONSUMER_GROUP": f"flink-validation-{suffix}",
        "FLINK_KAFKA_STARTUP_MODE": "earliest-offset",
        "FLINK_CHECKPOINT_INTERVAL_MS": "1000",
        "FLINK_CHECKPOINT_MIN_PAUSE_MS": "100",
        "FLINK_CHECKPOINT_STORAGE": f"file:///tmp/flink-checkpoints-{suffix}",
    }
    job = subprocess.Popen(
        [sys.executable, "-m", "projects.flight_ops_intelligence.flink.job"],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0,
    )
    producer = Producer({"bootstrap.servers": broker, "acks": "all"})
    state = next(FlightSimulator(9, 1, (-1, 30, 1, 34), 0, 0, 100).states())
    valid = map_state_vector(state, source="simulator").to_json()
    producer.produce(raw_topic, key=b"valid-aircraft", value=valid)
    producer.produce(raw_topic, key=b"broken-aircraft", value=b"{not-json")
    producer.flush(10)

    valid_consumer = Consumer(
        {"bootstrap.servers": broker, "group.id": f"valid-{suffix}", "auto.offset.reset": "earliest"}
    )
    invalid_consumer = Consumer(
        {"bootstrap.servers": broker, "group.id": f"invalid-{suffix}", "auto.offset.reset": "earliest"}
    )
    try:
        valid_result = _consume_one(valid_consumer, valid_topic, 45)
        invalid_result = _consume_one(invalid_consumer, invalid_topic, 45)
        assert valid_result["aircraft_id"] == "000000"
        assert valid_result["processing_metadata"]["validation_status"] == "VALID"
        assert invalid_result["error_code"] == "MALFORMED_JSON"
        assert invalid_result["kafka_topic"] == raw_topic
        assert invalid_result["kafka_offset"] >= 0
    finally:
        valid_consumer.close()
        invalid_consumer.close()
        job.terminate()
        try:
            job.wait(timeout=15)
        except subprocess.TimeoutExpired:
            job.kill()
        if job.returncode not in (None, 0, 1):
            stdout, stderr = job.communicate()
            pytest.fail(f"Flink job failed ({job.returncode})\nstdout:\n{stdout}\nstderr:\n{stderr}")
