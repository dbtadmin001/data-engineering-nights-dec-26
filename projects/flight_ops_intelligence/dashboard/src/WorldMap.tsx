import { useMemo } from "react";
import { CircleMarker, GeoJSON, MapContainer, Polyline, Tooltip } from "react-leaflet";
import { feature } from "topojson-client";
import countries from "world-atlas/countries-110m.json";
import type { FeatureCollection, Geometry } from "geojson";
import type { Objects, Topology } from "topojson-specification";
import type { FlightEvent, RegionalCoverage } from "./types";
import { eventStatus, isStale, number, timestamp } from "./format";
import "leaflet/dist/leaflet.css";

const category = {
  normal: { color: "#087458", fill: "#168566" },
  required: { color: "#945900", fill: "#e39a21" },
  failure: { color: "#861f1f", fill: "#bd3c3c" },
};

type PositionedEvent = FlightEvent & { latitude: number; longitude: number };
type Track = { aircraftId: string; events: PositionedEvent[]; latest: PositionedEvent; segments: [number, number][][] };

function buildSegments(events: PositionedEvent[]) {
  const segments: [number, number][][] = [];
  let current: [number, number][] = [];
  events.forEach((event, index) => {
    const previous = events[index - 1];
    if (previous && Math.abs(event.longitude - previous.longitude) > 180) {
      if (current.length > 1) segments.push(current);
      current = [];
    }
    current.push([event.latitude, event.longitude]);
  });
  if (current.length > 1) segments.push(current);
  return segments;
}

function tracksFrom(events: FlightEvent[]): Track[] {
  const grouped = new Map<string, PositionedEvent[]>();
  events.forEach((event) => {
    if (event.latitude == null || event.longitude == null) return;
    const positioned = event as PositionedEvent;
    grouped.set(event.aircraft_id, [...(grouped.get(event.aircraft_id) || []), positioned]);
  });
  return [...grouped.entries()].map(([aircraftId, observations]) => {
    const ordered = observations.sort((a, b) => Date.parse(a.event_time) - Date.parse(b.event_time));
    return { aircraftId, events: ordered, latest: ordered.at(-1)!, segments: buildSegments(ordered) };
  });
}

export default function WorldMap({ events, onSelect, limitedRegions }: {
  events: FlightEvent[];
  onSelect: (event: FlightEvent) => void;
  limitedRegions: RegionalCoverage[];
}) {
  const tracks = useMemo(() => tracksFrom(events), [events]);
  const segmentCount = tracks.reduce((total, track) => total + track.segments.length, 0);
  const land = useMemo(() => feature(
    countries as unknown as Topology<Objects<Geometry>>,
    (countries as unknown as Topology).objects.countries,
  ) as unknown as FeatureCollection, []);

  return <div className="world-map-shell">
    <MapContainer
      className="world-map"
      center={[18, 5]}
      zoom={2}
      minZoom={2}
      maxZoom={8}
      maxBounds={[[-85, -180], [85, 180]]}
      worldCopyJump
      zoomControl
      attributionControl={false}
      preferCanvas={import.meta.env.MODE !== "test"}
    >
      <GeoJSON data={land} style={{ color: "#8aabb0", weight: 0.7, fillColor: "#edf4f2", fillOpacity: 1 }} />
      {tracks.flatMap((track) => {
        const status = eventStatus(track.latest) as keyof typeof category;
        const palette = category[status];
        return track.segments.map((positions, index) =>
          <Polyline key={`${track.aircraftId}-${index}`} positions={positions} pathOptions={{ color: palette.fill, weight: 1.7, opacity: 0.55, dashArray: "5 5" }} />,
        );
      })}
      {tracks.filter((track) => eventStatus(track.latest) === "required").map((track) =>
        <CircleMarker
          key={`${track.latest.event_id}-halo`}
          center={[track.latest.latitude, track.latest.longitude]}
          radius={11}
          interactive={false}
          pathOptions={{ color: "#e39a21", fillColor: "#e39a21", opacity: 0.28, fillOpacity: 0.2, weight: 2 }}
        />,
      )}
      {tracks.map((track) => {
        const event = track.latest;
        const status = eventStatus(event) as keyof typeof category;
        const palette = category[status];
        return <CircleMarker
          key={event.event_id}
          className={`aircraft-marker ${status}${isStale(event.event_time) ? " stale" : ""}`}
          center={[event.latitude, event.longitude]}
          radius={isStale(event.event_time) ? 6 : 7}
          pathOptions={{
            color: isStale(event.event_time) ? "#263f4b" : palette.color,
            fillColor: palette.fill,
            fillOpacity: 0.92,
            weight: isStale(event.event_time) ? 2 : 2.5,
            dashArray: isStale(event.event_time) ? "3 3" : undefined,
          }}
          eventHandlers={{ click: () => onSelect(event) }}
        >
          <Tooltip direction="top" offset={[0, -5]}>
            <b>{event.callsign || track.aircraftId}</b>
            <span>{number(event.altitude_feet)} ft · {track.events.length} observations</span>
            <span>{event.nearest_airport_code ? `Nearest ${event.nearest_airport_code}` : "No airport match"} · {timestamp(event.event_time)}</span>
          </Tooltip>
        </CircleMarker>;
      })}
    </MapContainer>
    <div className="map-caption">
      <b>{number(tracks.length)} aircraft</b>
      <span>{number(events.length)} observations</span>
      <span>{segmentCount ? "Dashed paths connect recorded positions—not filed flight plans." : "Latest positions, geographically balanced across occupied grid cells."}</span>
    </div>
    {!!limitedRegions.length && <div className="coverage-flags" aria-label="Regions with limited source observations">
      <b>Limited source observations</b>
      {limitedRegions.map((region) => <span key={region.region}>{region.region.replaceAll("_", " ")} · {region.aircraft_count}</span>)}
    </div>}
    <div className="sr-only" aria-label="Aircraft positions">
      {tracks.map(({ latest, events: observations }) =>
        <button key={latest.event_id} onClick={() => onSelect(latest)}>
          {latest.aircraft_id}, {number(latest.altitude_feet)} feet, {observations.length} recorded positions
        </button>,
      )}
    </div>
  </div>;
}
