import pytest

from projects.flight_ops_intelligence.flink.settings import FlinkSettings
from projects.flight_ops_intelligence.modules.settings import ConfigurationError


def test_rule_settings_defaults(monkeypatch):
    for name in (
        "FLIGHT_LOW_ALTITUDE_THRESHOLD_FEET",
        "FLIGHT_MAX_ALTITUDE_THRESHOLD_FEET",
        "FLIGHT_ENRICH_ON_GROUND",
    ):
        monkeypatch.delenv(name, raising=False)
    settings = FlinkSettings.from_environment()
    assert settings.altitude_threshold_feet == 5000
    assert settings.maximum_altitude_threshold_feet == 60000
    assert settings.enrich_on_ground is True


def test_threshold_configuration_must_be_numeric(monkeypatch):
    monkeypatch.setenv("FLIGHT_LOW_ALTITUDE_THRESHOLD_FEET", "low")
    with pytest.raises(ConfigurationError, match="numeric"):
        FlinkSettings.from_environment()


def test_threshold_configuration_has_upper_bound(monkeypatch):
    monkeypatch.setenv("FLIGHT_LOW_ALTITUDE_THRESHOLD_FEET", "61000")
    with pytest.raises(ValueError, match="cannot exceed"):
        FlinkSettings.from_environment()
