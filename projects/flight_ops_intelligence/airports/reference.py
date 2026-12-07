"""Canonical airport model, validation, grid index, and nearest matching."""

from __future__ import annotations

import csv
import hashlib
import json
import math
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from typing import Any, Iterable


EARTH_RADIUS_KM = 6371.0088
REQUIRED_COLUMNS = {"id", "ident", "type", "name", "latitude_deg", "longitude_deg"}


@dataclass(frozen=True)
class Airport:
    airport_id: str
    ident: str
    name: str
    airport_type: str
    latitude: float
    longitude: float
    elevation_feet: float | None
    country_code: str | None
    municipality: str | None
    scheduled_service: bool
    relevant: bool
    source_version: str
    loaded_at: str


@dataclass(frozen=True)
class InvalidAirport:
    row_number: int
    airport_id: str | None
    ident: str | None
    error_code: str
    error_message: str
    source_version: str
    loaded_at: str


@dataclass(frozen=True)
class MatchPolicy:
    cell_size_degrees: float = 1.0
    maximum_distance_km: float = 250.0
    eligible_types: tuple[str, ...] = ("large_airport", "medium_airport", "small_airport")

    def __post_init__(self) -> None:
        if not 0.1 <= self.cell_size_degrees <= 10:
            raise ValueError("cell size must be between 0.1 and 10 degrees")
        if self.maximum_distance_km <= 0:
            raise ValueError("maximum distance must be positive")
        if not self.eligible_types:
            raise ValueError("at least one airport type must be eligible")


@dataclass(frozen=True)
class MatchResult:
    status: str
    airport: Airport | None
    distance_km: float | None
    candidates_examined: int
    method: str = "LAT_LON_GRID_HAVERSINE_V1"


def load_airports(path: Path, policy: MatchPolicy) -> tuple[list[Airport], list[InvalidAirport], str]:
    content = path.read_bytes()
    version = hashlib.sha256(content).hexdigest()
    loaded_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    valid: list[Airport] = []
    invalid: list[InvalidAirport] = []
    seen_ids: set[str] = set()
    seen_identifiers: set[str] = set()
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        missing = REQUIRED_COLUMNS - set(reader.fieldnames or ())
        if missing:
            raise ValueError(f"airports CSV missing columns: {', '.join(sorted(missing))}")
        for row_number, row in enumerate(reader, start=2):
            airport_id, ident = (row.get("id") or "").strip(), (row.get("ident") or "").strip().upper()
            try:
                if not airport_id:
                    raise _Invalid("MISSING_AIRPORT_ID", "airport ID is required")
                if airport_id in seen_ids:
                    raise _Invalid("DUPLICATE_AIRPORT_ID", f"duplicate airport ID {airport_id}")
                if not ident:
                    raise _Invalid("MISSING_IDENTIFIER", "airport identifier is required")
                if ident in seen_identifiers:
                    raise _Invalid("DUPLICATE_IDENTIFIER", f"duplicate airport identifier {ident}")
                name = (row.get("name") or "").strip()
                if not name:
                    raise _Invalid("MISSING_NAME", "airport name is required")
                airport_type = (row.get("type") or "").strip()
                if airport_type not in policy.eligible_types:
                    raise _Invalid("UNSUPPORTED_AIRPORT_TYPE", f"unsupported airport type {airport_type}")
                latitude = _coordinate(row.get("latitude_deg"), -90, 90, "latitude")
                longitude = _coordinate(row.get("longitude_deg"), -180, 180, "longitude")
                elevation = _optional_float(row.get("elevation_ft"))
                airport = Airport(
                    airport_id=airport_id,
                    ident=ident,
                    name=name,
                    airport_type=airport_type,
                    latitude=latitude,
                    longitude=longitude,
                    elevation_feet=elevation,
                    country_code=(row.get("iso_country") or "").strip() or None,
                    municipality=(row.get("municipality") or "").strip() or None,
                    scheduled_service=(row.get("scheduled_service") or "").strip().lower() == "yes",
                    relevant=True,
                    source_version=version,
                    loaded_at=loaded_at,
                )
                valid.append(airport)
                seen_ids.add(airport_id)
                seen_identifiers.add(ident)
            except (_Invalid, ValueError) as error:
                code = error.code if isinstance(error, _Invalid) else "INVALID_NUMERIC_VALUE"
                invalid.append(
                    InvalidAirport(
                        row_number, airport_id or None, ident or None, code, str(error), version, loaded_at
                    )
                )
    return valid, invalid, version


class _Invalid(ValueError):
    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


def _coordinate(raw: str | None, minimum: float, maximum: float, name: str) -> float:
    if raw is None or not raw.strip():
        raise _Invalid("MISSING_LOCATION", f"{name} is required")
    value = float(raw)
    if not math.isfinite(value) or not minimum <= value <= maximum:
        raise _Invalid("INVALID_COORDINATE", f"{name} outside [{minimum}, {maximum}]")
    return value


def _optional_float(raw: str | None) -> float | None:
    return float(raw) if raw is not None and raw.strip() else None


def cell_key(latitude: float, longitude: float, cell_size: float) -> str:
    lat_index = min(math.floor((latitude + 90) / cell_size), math.ceil(180 / cell_size) - 1)
    normalized_lon = ((longitude + 180) % 360) - 180
    lon_index = min(math.floor((normalized_lon + 180) / cell_size), math.ceil(360 / cell_size) - 1)
    return f"{lat_index}:{lon_index}"


def build_grid(airports: Iterable[Airport], cell_size: float) -> dict[str, tuple[Airport, ...]]:
    mutable: dict[str, list[Airport]] = {}
    for airport in airports:
        mutable.setdefault(cell_key(airport.latitude, airport.longitude, cell_size), []).append(airport)
    return {key: tuple(sorted(values, key=lambda item: (item.ident, item.airport_id))) for key, values in mutable.items()}


def candidate_cell_keys(latitude: float, longitude: float, policy: MatchPolicy) -> set[str]:
    lat_delta = policy.maximum_distance_km / 110.574
    cos_lat = abs(math.cos(math.radians(latitude)))
    lon_delta = 180.0 if cos_lat < 1e-6 else min(180.0, policy.maximum_distance_km / (111.320 * cos_lat))
    lat_min, lat_max = max(-90.0, latitude - lat_delta), min(90.0, latitude + lat_delta)
    lat_steps = range(
        math.floor((lat_min + 90) / policy.cell_size_degrees),
        math.floor((lat_max + 90) / policy.cell_size_degrees) + 1,
    )
    lon_count = math.ceil(360 / policy.cell_size_degrees)
    if lon_delta >= 180:
        lon_steps = list(range(lon_count))
    else:
        start = math.floor((longitude - lon_delta + 180) / policy.cell_size_degrees)
        end = math.floor((longitude + lon_delta + 180) / policy.cell_size_degrees)
        lon_steps = [index % lon_count for index in range(start, end + 1)]
    return {f"{lat}:{lon}" for lat in lat_steps for lon in lon_steps}


def nearest_airport(
    latitude: Any,
    longitude: Any,
    grid: dict[str, tuple[Airport, ...]],
    policy: MatchPolicy,
) -> MatchResult:
    try:
        lat, lon = float(latitude), float(longitude)
        if not math.isfinite(lat) or not math.isfinite(lon) or not -90 <= lat <= 90 or not -180 <= lon <= 180:
            raise ValueError
    except (TypeError, ValueError):
        return MatchResult("INVALID_LOCATION", None, None, 0)
    if not grid:
        return MatchResult("REFERENCE_UNAVAILABLE", None, None, 0)
    candidates: list[Airport] = []
    for key in candidate_cell_keys(lat, lon, policy):
        candidates.extend(grid.get(key, ()))
    if not candidates:
        return MatchResult("NO_CANDIDATE", None, None, 0)
    ranked = sorted(
        ((haversine_km(lat, lon, airport.latitude, airport.longitude), airport) for airport in candidates),
        key=lambda item: (round(item[0], 9), item[1].ident, item[1].airport_id),
    )
    distance, airport = ranked[0]
    if distance > policy.maximum_distance_km:
        return MatchResult("BEYOND_MAX_DISTANCE", airport, distance, len(candidates))
    return MatchResult("MATCHED", airport, distance, len(candidates))


def brute_force(latitude: float, longitude: float, airports: Iterable[Airport]) -> tuple[Airport, float]:
    return min(
        ((airport, haversine_km(latitude, longitude, airport.latitude, airport.longitude)) for airport in airports),
        key=lambda item: (round(item[1], 9), item[0].ident, item[0].airport_id),
    )


def benchmark(
    points: Iterable[tuple[float, float]],
    airports: list[Airport],
    grid: dict[str, tuple[Airport, ...]],
    policy: MatchPolicy,
) -> dict[str, float]:
    points = list(points)
    started = perf_counter()
    indexed = [nearest_airport(lat, lon, grid, policy) for lat, lon in points]
    indexed_seconds = perf_counter() - started
    started = perf_counter()
    baseline = [brute_force(lat, lon, airports) for lat, lon in points]
    brute_seconds = perf_counter() - started
    comparable = [
        result.airport and result.airport.airport_id == expected[0].airport_id
        for result, expected in zip(indexed, baseline)
        if expected[1] <= policy.maximum_distance_km
    ]
    return {
        "points": float(len(points)),
        "airports": float(len(airports)),
        "indexed_seconds": indexed_seconds,
        "brute_force_seconds": brute_seconds,
        "speedup": brute_seconds / max(indexed_seconds, 1e-12),
        "within_range_accuracy": sum(comparable) / len(comparable) if comparable else 1.0,
        "average_candidates": sum(item.candidates_examined for item in indexed) / max(len(indexed), 1),
    }


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lon = math.radians(((lon2 - lon1 + 180) % 360) - 180)
    value = math.sin(delta_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lon / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(value))


def attach_match(event: dict[str, Any], result: MatchResult, matched_at: str | None = None) -> dict[str, Any]:
    output = dict(event)
    airport = result.airport
    output["airport_enrichment"] = {
        "nearest_airport_id": airport.airport_id if airport else None,
        "nearest_airport_code": airport.ident if airport else None,
        "nearest_airport_name": airport.name if airport else None,
        "nearest_airport_type": airport.airport_type if airport else None,
        "nearest_airport_distance_km": round(result.distance_km, 3) if result.distance_km is not None else None,
        "airport_reference_version": airport.source_version if airport else None,
        "airport_matching_method": result.method,
        "airport_match_status": result.status,
        "airport_match_timestamp": matched_at or datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "candidate_airports_examined": result.candidates_examined,
    }
    return output


def airport_to_dict(airport: Airport) -> dict[str, Any]:
    return asdict(airport)


def airport_from_dict(value: dict[str, Any]) -> Airport:
    return Airport(**value)


def grid_record(version: str, key: str, airports: tuple[Airport, ...]) -> str:
    return json.dumps(
        {"operation": "UPSERT_CELL", "version": version, "cell": key, "airports": [airport_to_dict(a) for a in airports]},
        separators=(",", ":"),
        sort_keys=True,
    )
