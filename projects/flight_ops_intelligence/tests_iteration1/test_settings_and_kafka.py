from __future__ import annotations

import pytest

from projects.flight_ops_intelligence.modules.kafka_publisher import KafkaPublisher
from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector
from projects.flight_ops_intelligence.modules.settings import ConfigurationError, IngestionSettings

from .test_canonical import state_vector


class FakeProducer:
    def __init__(self, configuration):
        self.configuration = configuration
        self.messages = []

    def produce(self, topic, key, value, callback):
        self.messages.append((topic, key, value))
        callback(None, object())

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        return 0


def test_kafka_key_serialization_and_idempotent_configuration():
    publisher = KafkaPublisher("broker:9092", "aviation.aircraft.raw", producer_factory=FakeProducer)
    event = map_state_vector(state_vector())
    publisher.publish(event)
    topic, key, value = publisher._producer.messages[0]
    assert topic == "aviation.aircraft.raw"
    assert key == b"3c675a"
    assert value == event.to_json()
    assert publisher._producer.configuration["enable.idempotence"] is True
    assert publisher.close() == 0


def test_configuration_defaults(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith(("FLIGHT_", "OPENSKY_", "KAFKA_", "SIMULATOR_")):
            monkeypatch.delenv(name, raising=False)
    settings = IngestionSettings.from_environment()
    assert settings.source == "simulator"
    assert settings.kafka_topic == "aviation.aircraft.raw"
    assert settings.opensky_client_id is None


def test_configuration_rejects_partial_credentials(monkeypatch):
    monkeypatch.setenv("OPENSKY_CLIENT_ID", "id")
    monkeypatch.delenv("OPENSKY_CLIENT_SECRET", raising=False)
    with pytest.raises(ConfigurationError, match="supplied together"):
        IngestionSettings.from_environment()


def test_configuration_reads_credentials_file_without_exposing_values(monkeypatch, tmp_path):
    credentials = tmp_path / "opensky.json"
    credentials.write_text('{"clientId":"file-id","clientSecret":"file-secret"}', encoding="utf-8")
    monkeypatch.delenv("OPENSKY_CLIENT_ID", raising=False)
    monkeypatch.delenv("OPENSKY_CLIENT_SECRET", raising=False)
    monkeypatch.setenv("OPENSKY_CREDENTIALS_FILE", str(credentials))
    settings = IngestionSettings.from_environment()
    assert settings.opensky_client_id == "file-id"
    assert settings.opensky_client_secret == "file-secret"


def test_configuration_rejects_bad_bounds(monkeypatch):
    monkeypatch.setenv("FLIGHT_BOUNDING_BOX", "10,20,-10,40")
    with pytest.raises(ConfigurationError, match="invalid"):
        IngestionSettings.from_environment()
