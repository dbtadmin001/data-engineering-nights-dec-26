# Iteration 4 — Conditional Low-Altitude Routing

## Scope

```text
aviation.aircraft.unique
  -> LOW_ALTITUDE_WEATHER_ENRICHMENT v1
  -> aviation.aircraft.enrichment_required
     aviation.aircraft.enrichment_not_required
```

Open-Meteo is not called. Asynchronous I/O, caching, airport matching,
Iceberg, Trino, FastAPI, and the dashboard remain deferred.

## Rule

Default:

```text
altitude_feet < 5,000
```

The rule is implemented in `flink/rules.py`, independent of the Flink entry
point. The threshold is defined once through
`FLIGHT_LOW_ALTITUDE_THRESHOLD_FEET`, must be positive, and cannot exceed the
configurable safety ceiling (`60,000` feet by default).

The gate exists to avoid spending external API capacity on aircraft for which
weather enrichment is not operationally relevant. It is intentionally a
generic, explainable decision pattern: another domain can implement the same
interface with different evaluated fields and reason codes.

## Boundary semantics

- `< threshold`: `ENRICHMENT_REQUIRED`.
- `== threshold`: `NOT_REQUIRED`.
- `> threshold`: `NOT_REQUIRED`.
- Precision is not rounded before comparison.
- Negative altitude is accepted and below the positive threshold. This
  supports legitimate below-sea-level/on-ground observations.
- Null or non-numeric altitude: explicit `BUSINESS_RULE_FAILURE` sent to the
  existing invalid topic.
- On-ground aircraft are enriched by default because local airport weather
  remains relevant. Set `FLIGHT_ENRICH_ON_GROUND=false` to route them as
  `NOT_REQUIRED` with reason `ON_GROUND_EXCLUDED`.

## Explainability contract

Every routed event includes:

- rule ID, version, and name;
- evaluation timestamp;
- input altitude;
- threshold and comparison operator;
- evaluated fields;
- outcome and reason code;
- on-ground input and configured on-ground policy.

Required events have `weather_enrichment_status=PENDING`. Not-required events
always have `weather_enrichment_status=NOT_REQUIRED`; no consumer must infer
this state from a null weather response.

## Metrics

The Flink operator registers:

- `events_evaluated`;
- `enrichment_required_events`;
- `not_required_events`;
- `rule_evaluation_failures`;
- counters for every current reason code.

Selection percentage is derived as:

```text
100 * enrichment_required_events / events_evaluated
```

The threshold currently in use is deployment configuration and is also
embedded in every decision. This keeps both metrics and individual decisions
reconstructable without a mutable external rule lookup.

## Run and inspect

```bash
docker compose --profile flight-integration up -d --build flight-kafka flight-flink-rule-gate
docker compose exec flight-kafka rpk topic create aviation.aircraft.unique aviation.aircraft.enrichment_required aviation.aircraft.enrichment_not_required aviation.aircraft.invalid -X brokers=localhost:9092
docker compose exec flight-kafka rpk topic consume aviation.aircraft.enrichment_required -X brokers=localhost:9092
docker compose exec flight-kafka rpk topic consume aviation.aircraft.enrichment_not_required -X brokers=localhost:9092
```

Fast tests:

```bash
pytest projects/flight_ops_intelligence/tests_iteration4 -q
ruff check projects/flight_ops_intelligence/flink projects/flight_ops_intelligence/tests_iteration4
```

Opt-in runtime test:

```powershell
$env:FLIGHT_FLINK_RULE_INTEGRATION = "1"
pytest projects/flight_ops_intelligence/tests_integration/test_flink_rule_gate.py -q
```

## Current limitations

- Runtime routing remains unverified until the PyFlink container build issue
  documented in Iterations 2 and 3 is resolved.
- Output is at least once and may contain duplicates around failures.
- Rule configuration is loaded at job startup; changing it requires a
  controlled restart.
- Selection percentage is derived from counters rather than emitted as a
  separate gauge.
- Null altitude is allowed by the older canonical contract but is rejected at
  this gate; a future contract revision should align that upstream semantic.
