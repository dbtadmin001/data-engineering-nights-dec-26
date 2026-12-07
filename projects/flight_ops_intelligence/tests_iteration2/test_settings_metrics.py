import pytest

from projects.flight_ops_intelligence.flink.metrics import failure_metric_name
from projects.flight_ops_intelligence.flink.settings import FlinkSettings
from projects.flight_ops_intelligence.modules.settings import ConfigurationError


def test_flink_settings_defaults(monkeypatch):
    for name in (
        "KAFKA_VALID_TOPIC",
        "KAFKA_INVALID_TOPIC",
        "FLINK_KAFKA_CONSUMER_GROUP",
        "FLINK_KAFKA_STARTUP_MODE",
    ):
        monkeypatch.delenv(name, raising=False)
    settings = FlinkSettings.from_environment()
    assert settings.valid_topic == "aviation.aircraft.valid"
    assert settings.quarantine_topic == "aviation.aircraft.invalid"
    assert settings.checkpoint_interval_ms == 10000


def test_bad_startup_mode_is_rejected(monkeypatch):
    monkeypatch.setenv("FLINK_KAFKA_STARTUP_MODE", "random")
    with pytest.raises(ConfigurationError, match="STARTUP_MODE"):
        FlinkSettings.from_environment()


def test_failure_metric_names_are_safe():
    assert failure_metric_name("MALFORMED-JSON") == "failures_by_error_code.malformed_json"
