"""Shared ingestion pipeline and CLI for OpenSky and simulator modes."""

from __future__ import annotations

import json
import logging
import os
import signal
import time
import urllib.error
from collections import Counter
from datetime import UTC, datetime

from .canonical import EventValidationError
from .kafka_publisher import KafkaPublisher
from .opensky_ingestion import OpenSkyClient, map_state_vector
from .settings import IngestionSettings
from .simulator import FlightSimulator

LOGGER = logging.getLogger(__name__)


class JsonLogFormatter(logging.Formatter):
    """Small JSON formatter with selected operational context fields."""

    CONTEXT_FIELDS = (
        "event_id",
        "aircraft_id",
        "attempt",
        "delay_seconds",
        "error_type",
        "reason",
        "published",
        "failed",
        "remaining",
    )

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "time": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for name in self.CONTEXT_FIELDS:
            if hasattr(record, name):
                payload[name] = getattr(record, name)
        return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def configure_logging(level: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    logging.basicConfig(level=level, handlers=[handler], force=True)


def publish_states(states, publisher: KafkaPublisher, source: str) -> Counter:
    counters: Counter = Counter(source_records_received=0, canonical_events_created=0, invalid_source_records=0)
    seen: set[str] = set()
    ingested_at = datetime.now(UTC)
    for state in states:
        counters["source_records_received"] += 1
        try:
            event = map_state_vector(state, ingested_at=ingested_at, source=source)
        except (EventValidationError, TypeError, ValueError) as error:
            counters["invalid_source_records"] += 1
            LOGGER.warning("invalid_source_record", extra={"error_type": type(error).__name__, "reason": str(error)})
            continue
        if event.event_id in seen:
            counters["duplicate_source_observations"] += 1
        seen.add(event.event_id)
        publisher.publish(event)
        counters["canonical_events_created"] += 1
    return counters


def main() -> int:
    settings = IngestionSettings.from_environment()
    configure_logging(settings.log_level)
    stopping = False

    def stop(_signum, _frame) -> None:
        nonlocal stopping
        stopping = True
        LOGGER.info("shutdown_requested")

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    publisher = KafkaPublisher(
        settings.kafka_bootstrap_servers,
        settings.kafka_topic,
        settings.kafka_acks,
        settings.kafka_retries,
        settings.kafka_delivery_timeout_ms,
    )
    totals: Counter = Counter()
    try:
        if settings.source == "simulator":
            simulator = FlightSimulator(
                settings.simulator_seed,
                settings.simulator_event_count,
                settings.bounds,
                settings.simulator_invalid_percent,
                settings.simulator_duplicate_percent,
                settings.simulator_low_altitude_percent,
                base_time_epoch=(
                    # End the simulated event-time range at "now". Starting at
                    # now made all but the first records appear future-dated
                    # when the producer runs faster than real time.
                    int(datetime.now(UTC).timestamp()) - settings.simulator_event_count
                    if os.getenv("SIMULATOR_REALTIME", "false").lower() == "true"
                    else None
                ),
            )
            for state in simulator.states():
                if stopping:
                    break
                totals.update(publish_states([state], publisher, "simulator"))
                if settings.simulator_interval_seconds:
                    time.sleep(settings.simulator_interval_seconds)
        else:
            client = OpenSkyClient(
                settings.opensky_url,
                settings.request_timeout_seconds,
                settings.max_retries,
                settings.opensky_client_id,
                settings.opensky_client_secret,
                settings.opensky_token_url,
            )
            while not stopping:
                LOGGER.info("api_poll")
                totals["api_polls"] += 1
                try:
                    states = client.fetch_states(settings.bounds)
                except (urllib.error.URLError, TimeoutError, OSError, ValueError) as error:
                    # A long-running source must survive transient provider,
                    # TLS/proxy and response-read failures. The client already
                    # retries an individual request; this outer boundary keeps
                    # the next scheduled poll alive after those retries expire.
                    totals["source_poll_failures"] += 1
                    LOGGER.error(
                        "source_poll_failed",
                        extra={"error_type": type(error).__name__, "reason": str(error)},
                    )
                else:
                    totals.update(publish_states(states, publisher, "opensky"))
                if not stopping:
                    time.sleep(settings.poll_interval_seconds)
    finally:
        remaining = publisher.close()
        totals["publish_failures"] += publisher.failed + remaining
        totals["events_published"] += publisher.published
        LOGGER.info("producer_summary %s", json.dumps(totals, sort_keys=True))
    return 0 if not totals["publish_failures"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
