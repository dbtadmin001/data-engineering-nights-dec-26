"""Deterministic OpenSky-like state-vector simulator."""

from __future__ import annotations

import random
from datetime import UTC, datetime
from typing import Any, Iterator


class FlightSimulator:
    def __init__(
        self,
        seed: int,
        event_count: int,
        bounds: tuple[float, float, float, float],
        invalid_percent: float,
        duplicate_percent: float,
        low_altitude_percent: float,
        base_time_epoch: int | None = None,
    ):
        self.seed = seed
        self.event_count = event_count
        self.bounds = bounds
        self.invalid_percent = invalid_percent
        self.duplicate_percent = duplicate_percent
        self.low_altitude_percent = low_altitude_percent
        self.base_time_epoch = base_time_epoch

    def states(self) -> Iterator[list[Any]]:
        rng = random.Random(self.seed)
        generated: list[list[Any]] = []
        base_time = self.base_time_epoch or int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())
        lamin, lomin, lamax, lomax = self.bounds
        for index in range(self.event_count):
            if generated and rng.random() * 100 < self.duplicate_percent:
                duplicate = list(rng.choice(generated))
                generated.append(duplicate)
                yield duplicate
                continue
            low = rng.random() * 100 < self.low_altitude_percent
            altitude = rng.uniform(50, 1523.9) if low else rng.uniform(3048, 12000)
            state: list[Any] = [
                f"{index:06x}",
                None if index % 7 == 0 else f"SIM{index:04d}",
                "Simulator",
                base_time + index,
                base_time + index,
                rng.uniform(lomin, lomax),
                rng.uniform(lamin, lamax),
                altitude,
                index % 11 == 0,
                None if index % 9 == 0 else rng.uniform(0, 280),
                None if index % 8 == 0 else rng.uniform(0, 359.999),
                0.0,
                None,
                altitude,
                None,
                False,
                0,
            ]
            if rng.random() * 100 < self.invalid_percent:
                if index % 2:
                    state[5] = None
                    state[6] = None
                else:
                    state[6] = 95.0
            elif index % 13 == 0:
                state[3] = base_time - 86400
            generated.append(state)
            yield state
