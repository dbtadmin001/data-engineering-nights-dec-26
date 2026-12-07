import pytest

from projects.flight_ops_intelligence.flink.settings import FlinkSettings
from projects.flight_ops_intelligence.modules.settings import ConfigurationError


def test_event_time_settings_defaults(monkeypatch):
    for name in (
        "FLINK_MAX_OUT_OF_ORDER_SECONDS",
        "FLINK_IDLE_SOURCE_TIMEOUT_SECONDS",
        "FLINK_MAX_EVENT_AGE_SECONDS",
        "FLINK_MAX_FUTURE_SKEW_SECONDS",
        "FLINK_DEDUPLICATION_TTL_SECONDS",
        "FLINK_STATE_BACKEND",
    ):
        monkeypatch.delenv(name, raising=False)
    settings = FlinkSettings.from_environment()
    assert settings.max_out_of_order_seconds == 30
    assert settings.idle_source_timeout_seconds == 60
    assert settings.deduplication_ttl_seconds == 86400
    assert settings.state_backend == "hashmap"


def test_ttl_must_exceed_out_of_order_window(monkeypatch):
    monkeypatch.setenv("FLINK_MAX_OUT_OF_ORDER_SECONDS", "60")
    monkeypatch.setenv("FLINK_DEDUPLICATION_TTL_SECONDS", "30")
    with pytest.raises(ConfigurationError, match="TTL"):
        FlinkSettings.from_environment()


def test_unknown_state_backend_is_rejected(monkeypatch):
    monkeypatch.setenv("FLINK_STATE_BACKEND", "redis")
    with pytest.raises(ConfigurationError, match="STATE_BACKEND"):
        FlinkSettings.from_environment()
