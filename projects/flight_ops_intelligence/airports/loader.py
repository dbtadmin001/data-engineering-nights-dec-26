"""Independent OurAirports snapshot loader and compacted Kafka publisher."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path

from projects.flight_ops_intelligence.modules.settings import ConfigurationError

from .reference import MatchPolicy, build_grid, grid_record, load_airports


@dataclass(frozen=True)
class ReferenceSettings:
    source_path: Path
    brokers: str
    reference_topic: str
    invalid_topic: str
    manifest_path: Path
    policy: MatchPolicy

    @classmethod
    def from_environment(cls) -> ReferenceSettings:
        try:
            cell_size = float(os.getenv("AIRPORT_GRID_CELL_DEGREES", "1"))
            max_distance = float(os.getenv("AIRPORT_MAX_MATCH_DISTANCE_KM", "250"))
        except ValueError as error:
            raise ConfigurationError("airport grid and distance settings must be numeric") from error
        return cls(
            source_path=Path(os.getenv("AIRPORTS_SOURCE_PATH", "projects/flight_ops_intelligence/airports.csv")),
            brokers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            reference_topic=os.getenv("KAFKA_AIRPORT_REFERENCE_TOPIC", "aviation.reference.airports"),
            invalid_topic=os.getenv("KAFKA_AIRPORT_INVALID_TOPIC", "aviation.reference.airports.invalid"),
            manifest_path=Path(os.getenv("AIRPORT_REFERENCE_MANIFEST", ".state/airport-reference-manifest.json")),
            policy=MatchPolicy(
                cell_size_degrees=cell_size,
                maximum_distance_km=max_distance,
                eligible_types=tuple(
                    item.strip()
                    for item in os.getenv(
                        "AIRPORT_ELIGIBLE_TYPES", "large_airport,medium_airport,small_airport"
                    ).split(",")
                    if item.strip()
                ),
            ),
        )


class ReferencePublisher:
    def __init__(self, settings: ReferenceSettings, producer_factory=None) -> None:
        if producer_factory is None:
            from confluent_kafka import Producer
            from confluent_kafka.admin import AdminClient, NewTopic

            admin = AdminClient({"bootstrap.servers": settings.brokers})
            futures = admin.create_topics(
                [
                    NewTopic(settings.reference_topic, 1, config={"cleanup.policy": "compact"}),
                    NewTopic(settings.invalid_topic, 1),
                ]
            )
            for future in futures.values():
                try:
                    future.result(10)
                except Exception as error:
                    if "TOPIC_ALREADY_EXISTS" not in str(error):
                        raise
            producer_factory = Producer
        self.settings = settings
        self.producer = producer_factory(
            {"bootstrap.servers": settings.brokers, "acks": "all", "enable.idempotence": True}
        )

    def publish(self, topic: str, key: str, value: str | None) -> None:
        self.producer.produce(topic, key=key.encode(), value=value.encode() if value is not None else None)
        self.producer.poll(0)

    def close(self) -> None:
        remaining = self.producer.flush(30)
        if remaining:
            raise RuntimeError(f"{remaining} airport reference messages were not delivered")


def publish_snapshot(settings: ReferenceSettings, publisher: ReferencePublisher) -> dict[str, object]:
    airports, invalid, version = load_airports(settings.source_path, settings.policy)
    grid = build_grid(airports, settings.policy.cell_size_degrees)
    previous = _read_manifest(settings.manifest_path)
    publisher.publish(
        settings.reference_topic,
        "__snapshot__",
        json.dumps({"operation": "SNAPSHOT_START", "version": version}, separators=(",", ":")),
    )
    new_keys = {f"{version}:{cell}" for cell in grid}
    for cell, values in sorted(grid.items()):
        publisher.publish(settings.reference_topic, f"{version}:{cell}", grid_record(version, cell, values))
    publisher.publish(
        settings.reference_topic,
        "__snapshot__",
        json.dumps(
            {
                "operation": "SNAPSHOT_END",
                "version": version,
                "record_count": len(airports),
                "cell_count": len(grid),
            },
            separators=(",", ":"),
        ),
    )
    for old_key in set(previous.get("keys", ())) - new_keys:
        publisher.publish(
            settings.reference_topic,
            old_key,
            json.dumps({"operation": "DELETE_CELL", "key": old_key}, separators=(",", ":")),
        )
    for item in invalid:
        publisher.publish(settings.invalid_topic, f"{version}:{item.row_number}", json.dumps(asdict(item), separators=(",", ":")))
    publisher.close()
    _write_manifest(settings.manifest_path, {"version": version, "keys": sorted(new_keys)})
    return {
        "version": version,
        "valid_records": len(airports),
        "invalid_records": len(invalid),
        "grid_cells": len(grid),
        "removed_cells": len(set(previous.get("keys", ())) - new_keys),
    }


def _read_manifest(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _write_manifest(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True), encoding="utf-8")
    temporary.replace(path)


def main() -> None:
    settings = ReferenceSettings.from_environment()
    print(json.dumps(publish_snapshot(settings, ReferencePublisher(settings)), sort_keys=True))


if __name__ == "__main__":
    main()
