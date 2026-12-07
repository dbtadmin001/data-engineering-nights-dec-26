"""Benchmark the grid against a global brute-force scan."""

from __future__ import annotations

import json
import random

from .loader import ReferenceSettings
from .reference import benchmark, build_grid, load_airports


def main() -> None:
    settings = ReferenceSettings.from_environment()
    airports, _, _ = load_airports(settings.source_path, settings.policy)
    grid = build_grid(airports, settings.policy.cell_size_degrees)
    randomizer = random.Random(42)
    sample = randomizer.sample(airports, min(100, len(airports)))
    points = [(airport.latitude + 0.01, airport.longitude + 0.01) for airport in sample]
    print(json.dumps(benchmark(points, airports, grid, settings.policy), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
