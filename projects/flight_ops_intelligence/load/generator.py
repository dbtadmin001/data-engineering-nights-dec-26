"""Deterministic load generator. It never calls OpenSky or Open-Meteo."""

from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Iterator


@dataclass(frozen=True)
class LoadProfile:
    seed: int = 11
    events_per_second: float = 100
    duration_seconds: float = 60
    aircraft: int = 500
    low_altitude_percent: float = 30
    invalid_percent: float = 1
    duplicate_percent: float = 2
    late_percent: float = 1
    cache_locality_percent: float = 70
    pattern: str = "steady"
    burst_multiplier: float = 5

    def __post_init__(self) -> None:
        percentages = (
            self.low_altitude_percent, self.invalid_percent, self.duplicate_percent,
            self.late_percent, self.cache_locality_percent,
        )
        if self.events_per_second <= 0 or self.duration_seconds <= 0 or self.aircraft <= 0:
            raise ValueError("rate, duration and aircraft must be positive")
        if any(not 0 <= value <= 100 for value in percentages):
            raise ValueError("percentages must be between 0 and 100")
        if self.pattern not in {"steady", "burst", "step"}:
            raise ValueError("pattern must be steady, burst or step")


def events(profile: LoadProfile) -> Iterator[dict]:
    rng = random.Random(profile.seed)
    count = round(profile.events_per_second * profile.duration_seconds)
    produced: list[dict] = []
    start = datetime(2026, 1, 1, tzinfo=UTC)
    locality = [(rng.uniform(-1, 1), rng.uniform(31, 33)) for _ in range(max(1, profile.aircraft // 20))]
    for index in range(count):
        if produced and rng.random() * 100 < profile.duplicate_percent:
            yield dict(rng.choice(produced))
            continue
        aircraft_id = f"{index % profile.aircraft:06x}"
        event_time = start + timedelta(seconds=index / profile.events_per_second)
        if rng.random() * 100 < profile.late_percent:
            event_time -= timedelta(hours=2)
        if rng.random() * 100 < profile.cache_locality_percent:
            latitude, longitude = rng.choice(locality)
        else:
            latitude, longitude = rng.uniform(-60, 70), rng.uniform(-170, 170)
        invalid = rng.random() * 100 < profile.invalid_percent
        low = rng.random() * 100 < profile.low_altitude_percent
        identity = sha256(f"{profile.seed}:{index}:{aircraft_id}".encode()).hexdigest()[:24]
        event = {
            "schema_version": 1, "event_id": identity, "event_type": "AIRCRAFT_POSITION",
            "source": "load-simulator", "aircraft_id": aircraft_id,
            "event_time": event_time.isoformat().replace("+00:00", "Z"),
            "ingested_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "latitude": 95 if invalid else round(latitude, 6), "longitude": round(longitude, 6),
            "altitude_feet": round(rng.uniform(100, 4999) if low else rng.uniform(5000, 39000), 2),
            "on_ground": False,
            "load_metadata": {"seed": profile.seed, "sequence": index, "pattern": profile.pattern},
        }
        produced.append(event)
        yield event


def rate_at(profile: LoadProfile, elapsed: float) -> float:
    if profile.pattern == "burst" and profile.duration_seconds * .4 <= elapsed <= profile.duration_seconds * .6:
        return profile.events_per_second * profile.burst_multiplier
    if profile.pattern == "step":
        return profile.events_per_second * (1 + int(4 * elapsed / profile.duration_seconds))
    return profile.events_per_second


def main() -> None:
    parser = argparse.ArgumentParser()
    for name, default, cast in (
        ("seed", 11, int), ("events-per-second", 100.0, float), ("duration-seconds", 60.0, float),
        ("aircraft", 500, int), ("low-altitude-percent", 30.0, float), ("invalid-percent", 1.0, float),
        ("duplicate-percent", 2.0, float), ("late-percent", 1.0, float),
        ("cache-locality-percent", 70.0, float), ("burst-multiplier", 5.0, float),
    ):
        parser.add_argument(f"--{name}", type=cast, default=default)
    parser.add_argument("--pattern", choices=["steady", "burst", "step"], default="steady")
    parser.add_argument("--output", default="-", help="NDJSON file or - for stdout")
    parser.add_argument("--pace", action="store_true", help="pace emission in wall-clock time")
    args = parser.parse_args()
    profile = LoadProfile(**{
        key.replace("-", "_"): value for key, value in vars(args).items() if key not in {"output", "pace"}
    })
    handle = open(args.output, "w", encoding="utf-8") if args.output != "-" else None
    target = handle or __import__("sys").stdout
    started = time.monotonic()
    try:
        for index, event in enumerate(events(profile)):
            if args.pace:
                elapsed = time.monotonic() - started
                due = index / rate_at(profile, elapsed)
                if due > elapsed:
                    time.sleep(due - elapsed)
            target.write(json.dumps(event, separators=(",", ":")) + "\n")
    finally:
        if handle:
            handle.close()
    print(json.dumps({"event": "load_complete", "profile": asdict(profile)}, sort_keys=True), file=__import__("sys").stderr)


if __name__ == "__main__":
    main()
