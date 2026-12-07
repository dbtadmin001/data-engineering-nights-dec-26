"""Validate streamed events and persist accepted records to MinIO object storage."""
from __future__ import annotations
from io import BytesIO
import json
import os
import time
from confluent_kafka import Consumer
from minio import Minio


def valid(event: dict) -> bool:
    return len(event.get("icao24", "")) == 6 and event.get("event_time") is not None


def main() -> None:
    consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "group.id": "flight-object-store-v1", "auto.offset.reset": "earliest", "enable.auto.commit": "false"})
    client = Minio(os.environ["MINIO_ENDPOINT"], access_key=os.environ["MINIO_ACCESS_KEY"], secret_key=os.environ["MINIO_SECRET_KEY"], secure=False)
    bucket, timeout = os.getenv("MINIO_BUCKET", "flight-lakehouse"), int(os.getenv("PROCESSOR_IDLE_TIMEOUT_SECONDS", "30"))
    deadline = time.monotonic() + timeout
    consumer.subscribe(["aviation.aircraft.raw"])
    try:
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            event = json.loads(message.value())
            if valid(event):
                payload = json.dumps(event, separators=(",", ":")).encode()
                client.put_object(bucket, f"silver/flight_events/{event['event_id']}.json", BytesIO(payload), len(payload), content_type="application/json")
            consumer.commit(message=message, asynchronous=False)
            deadline = time.monotonic() + timeout
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
