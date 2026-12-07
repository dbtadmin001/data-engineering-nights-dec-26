"""Produce deterministic, simulated flight events to the Kafka-compatible broker."""
from __future__ import annotations
import json
import os
import random
import time
from datetime import UTC, datetime
from confluent_kafka import Producer


def main() -> None:
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    randomizer = random.Random(int(os.getenv("SIMULATOR_SEED", "42")))
    count = int(os.getenv("SIMULATOR_EVENT_COUNT", "100"))
    interval = float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "0.1"))
    for number in range(count):
        event = {"event_id": f"sim-{number:06d}", "icao24": f"{randomizer.randrange(16**6):06x}", "event_time": datetime.now(UTC).isoformat(), "latitude": round(randomizer.uniform(-60, 60), 6), "longitude": round(randomizer.uniform(-180, 180), 6), "altitude_ft": randomizer.randrange(0, 42000)}
        producer.produce("aviation.aircraft.raw", key=event["icao24"], value=json.dumps(event))
        producer.poll(0)
        time.sleep(interval)
    producer.flush(15)


if __name__ == "__main__":
    main()
