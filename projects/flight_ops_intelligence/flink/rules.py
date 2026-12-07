"""Reusable, explainable conditional-enrichment rules."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

RULE_ID = "LOW_ALTITUDE_WEATHER_ENRICHMENT"
RULE_VERSION = "1"
RULE_NAME = "Low-altitude weather enrichment"
COMPARISON_OPERATOR = "<"


class RuleEvaluationError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class RuleDecision:
    rule_id: str
    rule_version: str
    rule_name: str
    evaluation_timestamp: str
    outcome: str
    reason_code: str
    input_altitude_feet: float
    threshold_feet: float
    comparison_operator: str
    evaluated_fields: tuple[str, ...]
    on_ground: bool
    enrich_on_ground: bool

    @property
    def enrichment_required(self) -> bool:
        return self.outcome == "ENRICHMENT_REQUIRED"

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["evaluated_fields"] = list(self.evaluated_fields)
        return payload


def validate_threshold(threshold_feet: float, maximum_threshold_feet: float = 60000) -> float:
    if isinstance(threshold_feet, bool) or not isinstance(threshold_feet, (int, float)):
        raise ValueError("altitude threshold must be numeric")
    threshold = float(threshold_feet)
    if threshold <= 0:
        raise ValueError("altitude threshold must be positive")
    if threshold > maximum_threshold_feet:
        raise ValueError(f"altitude threshold cannot exceed {maximum_threshold_feet:g} feet")
    return threshold


def evaluate_low_altitude_rule(
    event: dict[str, Any],
    threshold_feet: float,
    enrich_on_ground: bool,
    evaluated_at: datetime | None = None,
) -> RuleDecision:
    threshold = validate_threshold(threshold_feet)
    altitude = event.get("altitude_feet")
    if altitude is None:
        raise RuleEvaluationError("ALTITUDE_MISSING", "altitude_feet is required for rule evaluation")
    if isinstance(altitude, bool) or not isinstance(altitude, (int, float)):
        raise RuleEvaluationError("ALTITUDE_NOT_NUMERIC", "altitude_feet must be numeric")
    altitude = float(altitude)
    on_ground = bool(event.get("on_ground", False))
    if on_ground and not enrich_on_ground:
        outcome = "NOT_REQUIRED"
        reason = "ON_GROUND_EXCLUDED"
    elif altitude < threshold:
        outcome = "ENRICHMENT_REQUIRED"
        reason = "ALTITUDE_BELOW_THRESHOLD"
    else:
        outcome = "NOT_REQUIRED"
        reason = "ALTITUDE_AT_OR_ABOVE_THRESHOLD"
    timestamp = (evaluated_at or datetime.now(UTC)).astimezone(UTC).isoformat().replace("+00:00", "Z")
    return RuleDecision(
        rule_id=RULE_ID,
        rule_version=RULE_VERSION,
        rule_name=RULE_NAME,
        evaluation_timestamp=timestamp,
        outcome=outcome,
        reason_code=reason,
        input_altitude_feet=altitude,
        threshold_feet=threshold,
        comparison_operator=COMPARISON_OPERATOR,
        evaluated_fields=("altitude_feet", "on_ground"),
        on_ground=on_ground,
        enrich_on_ground=enrich_on_ground,
    )


def attach_rule_decision(event: dict[str, Any], decision: RuleDecision) -> dict[str, Any]:
    routed = dict(event)
    routed["weather_enrichment_required"] = decision.enrichment_required
    routed["rule_id"] = decision.rule_id
    routed["rule_version"] = decision.rule_version
    routed["rule_reason"] = decision.reason_code
    routed["rule_threshold_feet"] = decision.threshold_feet
    routed["rule_evaluation"] = decision.to_dict()
    if decision.enrichment_required:
        routed["weather_enrichment_status"] = "PENDING"
    else:
        routed["weather_enrichment_status"] = "NOT_REQUIRED"
    return routed


def rule_failure_record(event: dict[str, Any] | None, error: RuleEvaluationError) -> str:
    return json.dumps(
        {
            "error_category": "BUSINESS_RULE_FAILURE",
            "error_code": error.code,
            "error_message": str(error),
            "pipeline_stage": "conditional_enrichment_gate",
            "event": event,
            "event_id": event.get("event_id") if event else None,
            "aircraft_id": event.get("aircraft_id") if event else None,
            "failed_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "rule_id": RULE_ID,
            "rule_version": RULE_VERSION,
            "pipeline_version": "4.0.0",
        },
        separators=(",", ":"),
        sort_keys=True,
    )


class RuleMetrics:
    """Runtime-independent metric accumulator used by tests and adapters."""

    def __init__(self) -> None:
        self.events_evaluated = 0
        self.enrichment_required = 0
        self.not_required = 0
        self.evaluation_failures = 0
        self.by_reason: dict[str, int] = {}

    def record(self, decision: RuleDecision) -> None:
        self.events_evaluated += 1
        if decision.enrichment_required:
            self.enrichment_required += 1
        else:
            self.not_required += 1
        self.by_reason[decision.reason_code] = self.by_reason.get(decision.reason_code, 0) + 1

    @property
    def selection_rate_percent(self) -> float:
        return 0.0 if not self.events_evaluated else 100 * self.enrichment_required / self.events_evaluated
