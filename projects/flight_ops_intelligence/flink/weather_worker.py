"""Asynchronous Kafka weather worker for the Flink 2.1/Iceberg runtime."""

from __future__ import annotations

import asyncio
import json
import os
import signal

from confluent_kafka import Consumer, Producer

from .weather import OpenMeteoClient, WeatherSettings, WeatherStatus, failure_evidence


class WeatherWorker:
    def __init__(self) -> None:
        brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "flight-kafka:9092")
        self.input_topics = [
            os.getenv("KAFKA_ENRICHMENT_REQUIRED_TOPIC", "aviation.aircraft.enrichment_required"),
            os.getenv("KAFKA_ENRICHMENT_NOT_REQUIRED_TOPIC", "aviation.aircraft.enrichment_not_required"),
        ]
        self.output_topic = os.getenv("KAFKA_ENRICHED_TOPIC", "aviation.aircraft.enriched")
        self.failure_topic = os.getenv(
            "KAFKA_ENRICHMENT_FAILURE_TOPIC", "aviation.aircraft.enrichment_failures"
        )
        self.capacity = int(os.getenv("WEATHER_WORKER_CAPACITY", "32"))
        self.consumer = Consumer(
            {
                "bootstrap.servers": brokers,
                "group.id": os.getenv(
                    "WEATHER_WORKER_GROUP", "flight-interceptor-weather-worker-dev"
                ),
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.producer = Producer(
            {
                "bootstrap.servers": brokers,
                "enable.idempotence": True,
                "acks": "all",
            }
        )
        self.client = OpenMeteoClient(WeatherSettings.from_environment())
        self.stopping = False

    async def enrich(self, message) -> None:
        event = json.loads(message.value())
        result = await self.client.enrich(event)
        encoded = json.dumps(result, separators=(",", ":"), sort_keys=True).encode()
        self.producer.produce(
            self.output_topic,
            key=str(result.get("event_id", "")).encode(),
            value=encoded,
        )
        if result["weather_enrichment_status"] not in {
            WeatherStatus.SUCCESS.value,
            WeatherStatus.NOT_REQUIRED.value,
        }:
            self.producer.produce(
                self.failure_topic,
                key=str(result.get("event_id", "")).encode(),
                value=json.dumps(
                    failure_evidence(result), separators=(",", ":"), sort_keys=True
                ).encode(),
            )

    async def run(self) -> None:
        self.consumer.subscribe(self.input_topics)
        loop = asyncio.get_running_loop()
        try:
            while not self.stopping:
                messages = await loop.run_in_executor(
                    None, self.consumer.consume, self.capacity, 1.0
                )
                valid = [message for message in messages if not message.error()]
                if not valid:
                    continue
                await asyncio.gather(*(self.enrich(message) for message in valid))
                self.producer.flush(10)
                self.consumer.commit(asynchronous=False)
        finally:
            await self.client.close()
            self.producer.flush(10)
            self.consumer.close()


def main() -> None:
    worker = WeatherWorker()

    def stop(*_args) -> None:
        worker.stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    asyncio.run(worker.run())


if __name__ == "__main__":
    main()
