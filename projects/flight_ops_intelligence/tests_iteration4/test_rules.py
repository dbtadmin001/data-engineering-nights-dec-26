from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from projects.flight_ops_intelligence.flink.rules import (
    RuleEvaluationError,
    RuleMetrics,
    attach_rule_decision,
    evaluate_low_altitude_rule,
    rule_failure_record,
    validate_threshold,
)

EVALUATED_AT = datetime(2026, 1, 1, tzinfo=UTC)


def event(altitude, on_ground=False):
    return {"event_id": "event-1", "aircraft_id": "abc123", "altitude_feet": altitude, "on_ground": on_ground}


@pytest.mark.parametrize("altitude", [0, -10, 4999.999999])
def test_below_threshold_requires_enrichment(altitude):
    decision = evaluate_low_altitude_rule(event(altitude), 5000, True, EVALUATED_AT)
    assert decision.enrichment_required
    assert decision.reason_code == "ALTITUDE_BELOW_THRESHOLD"
    assert decision.comparison_operator == "<"


@pytest.mark.parametrize("altitude", [5000, 5000.000001, 35000])
def test_equal_or_above_threshold_is_not_required(altitude):
    decision = evaluate_low_altitude_rule(event(altitude), 5000, True, EVALUATED_AT)
    routed = attach_rule_decision(event(altitude), decision)
    assert not decision.enrichment_required
    assert routed["weather_enrichment_required"] is False
    assert routed["weather_enrichment_status"] == "NOT_REQUIRED"
    assert routed["rule_reason"] == "ALTITUDE_AT_OR_ABOVE_THRESHOLD"


def test_on_ground_policy_is_configurable():
    included = evaluate_low_altitude_rule(event(100, True), 5000, True, EVALUATED_AT)
    excluded = evaluate_low_altitude_rule(event(100, True), 5000, False, EVALUATED_AT)
    assert included.enrichment_required
    assert excluded.outcome == "NOT_REQUIRED"
    assert excluded.reason_code == "ON_GROUND_EXCLUDED"


@pytest.mark.parametrize(
    "altitude,code",
    [(None, "ALTITUDE_MISSING"), ("1000", "ALTITUDE_NOT_NUMERIC"), (True, "ALTITUDE_NOT_NUMERIC")],
)
def test_invalid_altitude_is_an_explicit_rule_failure(altitude, code):
    with pytest.raises(RuleEvaluationError) as error:
        evaluate_low_altitude_rule(event(altitude), 5000, True, EVALUATED_AT)
    assert error.value.code == code


@pytest.mark.parametrize("threshold", [0, -1, 60001, "5000", True])
def test_threshold_validation(threshold):
    with pytest.raises(ValueError):
        validate_threshold(threshold)


def test_explainable_metadata_is_complete():
    decision = evaluate_low_altitude_rule(event(1200), 5000, True, EVALUATED_AT)
    routed = attach_rule_decision(event(1200), decision)
    assert routed["rule_id"] == "LOW_ALTITUDE_WEATHER_ENRICHMENT"
    assert routed["rule_version"] == "1"
    assert routed["rule_threshold_feet"] == 5000
    assert routed["rule_evaluation"]["input_altitude_feet"] == 1200
    assert routed["rule_evaluation"]["evaluated_fields"] == ["altitude_feet", "on_ground"]
    assert routed["weather_enrichment_status"] == "PENDING"


def test_rule_metrics_expose_selection_rate_and_reasons():
    metrics = RuleMetrics()
    metrics.record(evaluate_low_altitude_rule(event(1000), 5000, True, EVALUATED_AT))
    metrics.record(evaluate_low_altitude_rule(event(10000), 5000, True, EVALUATED_AT))
    assert metrics.events_evaluated == 2
    assert metrics.enrichment_required == 1
    assert metrics.not_required == 1
    assert metrics.selection_rate_percent == 50
    assert metrics.by_reason == {"ALTITUDE_BELOW_THRESHOLD": 1, "ALTITUDE_AT_OR_ABOVE_THRESHOLD": 1}


def test_rule_failure_record_preserves_event_identity():
    record = json.loads(rule_failure_record(event(None), RuleEvaluationError("ALTITUDE_MISSING", "missing")))
    assert record["event_id"] == "event-1"
    assert record["error_category"] == "BUSINESS_RULE_FAILURE"
    assert record["pipeline_version"] == "4.0.0"
