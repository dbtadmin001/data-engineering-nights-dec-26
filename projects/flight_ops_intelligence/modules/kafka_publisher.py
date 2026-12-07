"""Kafka adapter kept separate from canonical/source logic."""

from __future__ import annotations

import logging
from collections.abc import Callable

from .canonical import CanonicalFlightEvent

LOGGER = logging.getLogger(__name__)


class KafkaPublisher:
    def __init__(
        self,
        brokers: str,
        topic: str,
        acks: str = "all",
        retries: int = 5,
        delivery_timeout_ms: int = 30000,
        producer_factory: Callable | None = None,
    ):
        if producer_factory is None:
            from confluent_kafka import Producer

            producer_factory = Producer
        self.topic = topic
        self._producer = producer_factory(
            {
                "bootstrap.servers": brokers,
                "acks": acks,
                "retries": retries,
                "delivery.timeout.ms": delivery_timeout_ms,
                "enable.idempotence": True,
            }
        )
        self.published = 0
        self.failed = 0

    def publish(self, event: CanonicalFlightEvent) -> None:
        def delivered(error, _message) -> None:
            if error:
                self.failed += 1
                LOGGER.error("event_publish_failed", extra={"event_id": event.event_id, "error": str(error)})
            else:
                self.published += 1

        self._producer.produce(self.topic, key=event.kafka_key.encode(), value=event.to_json(), callback=delivered)
        self._producer.poll(0)

    def close(self, timeout_seconds: float = 10) -> int:
        remaining = self._producer.flush(timeout_seconds)
        LOGGER.info("producer_shutdown", extra={"published": self.published, "failed": self.failed, "remaining": remaining})
        return remaining
