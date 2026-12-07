import { useEffect, useState } from "react";
import { api, queryString } from "./api";
import { duration, eventStatus, isStale, number, percent, timestamp } from "./format";
import { useApi } from "./hooks";
import type { Alert, Collection, FlightEvent, ObjectResult, Overview, RegionalCoverage, Trace } from "./types";
import WorldMap from "./WorldMap";
import "./styles.css";

type Page = "Overview" | "Live operations" | "Alerts" | "Pipeline health" | "Enrichment" | "Data quality" | "Historical" | "Event trace";
const pages: Page[] = ["Overview", "Live operations", "Alerts", "Pipeline health", "Enrichment", "Data quality", "Historical", "Event trace"];
const refresh = {
  overview: Number(import.meta.env.VITE_OVERVIEW_REFRESH_MS || 30000),
  live: Number(import.meta.env.VITE_LIVE_REFRESH_MS || 15000),
  health: Number(import.meta.env.VITE_HEALTH_REFRESH_MS || 15000),
};
const sourcePollMs = Number(import.meta.env.VITE_SOURCE_POLL_MS || 10000);
const cadence = (milliseconds: number) => milliseconds % 1000 ? `${milliseconds} ms` : `${milliseconds / 1000} s`;
const utcClock = (milliseconds?: number) => milliseconds ? new Date(milliseconds).toISOString().slice(11, 19) : "Awaiting first response";
const boundedWindow = (hours = 24) => {
  const end = new Date(); const start = new Date(end.getTime() - hours * 3600000);
  return queryString({ start: start.toISOString(), end: end.toISOString() });
};

function State({ loading, error, empty }: { loading: boolean; error: string; empty?: boolean }) {
  if (loading) return <div className="state" role="status">Receiving operational data…</div>;
  if (error) return <div className="state error" role="alert"><b>API degraded</b><span>{error}. Existing values may be stale.</span></div>;
  if (empty) return <div className="state">No records in this bounded time window.</div>;
  return null;
}

function Metric({ label, value, note }: { label: string; value: string; note?: string }) {
  return <article className="metric"><span>{label}</span><strong>{value}</strong>{note && <small>{note}</small>}</article>;
}

function OverviewPage() {
  const [window] = useState(() => boundedWindow());
  const overview = useApi((signal) => api.object<Overview>("/api/v1/overview", signal), refresh.overview);
  const alerts = useApi((signal) => api.collection<Alert>(`/api/v1/alerts?${window}&limit=100`, signal), refresh.overview);
  const row = overview.data?.data;
  const alertCount = alerts.data?.pagination?.returned;
  return <section>
    <PageHead eyebrow="Command view" title="Operational overview" text="A reconciled view from governed analytics—not an estimate from browser activity." />
    <State loading={overview.loading} error={overview.error} />
    <div className="metrics">
      <Metric label="Aircraft events · 24 h" value={number(row?.event_count)} />
      <Metric label="Low altitude · <5,000 ft" value={number(row?.low_altitude_event_count)} />
      <Metric label="Weather success" value={percent(row?.enrichment_success_percentage)} />
      <Metric label="Raw airport match" value={percent(row?.airport_match_percentage)} note="All events, including reference-unavailable startup records" />
      <Metric label="p95 end-to-end" value={duration(row?.p95_pipeline_latency_ms)} />
      <Metric label="Active alerts" value={alertCount == null ? "Unknown" : alertCount === 100 ? "100+" : number(alertCount)} note="Current governed window" />
    </div>
    <div className="split">
      <article className="panel"><h2>Evidence path</h2><div className="flow">
        {["Producer", "Kafka", "Flink", "Open-Meteo", "Iceberg", "Trino", "FastAPI"].map((item, index) =>
          <div key={item}><span className={item === "FastAPI" && !overview.error ? "dot known" : "dot"} />{item}<small>{item === "FastAPI" ? (overview.error ? "degraded" : "responding") : "status unknown"}</small>{index < 6 && <i>→</i>}</div>)}
      </div></article>
      <article className={`panel freshness ${isStale(row?.data_through) ? "warn" : ""}`}><p className="eyebrow">Data through</p><h2>{timestamp(row?.data_through)}</h2><p>{isStale(row?.data_through) ? "Freshness threshold exceeded. Investigate upstream evidence." : "Latest governed event is within the freshness threshold."}</p></article>
    </div>
  </section>;
}

function PageHead({ eyebrow, title, text }: { eyebrow: string; title: string; text: string }) {
  return <header className="page-head"><p className="eyebrow">{eyebrow}</p><h1>{title}</h1><p>{text}</p></header>;
}

function LivePage() {
  const [paused, setPaused] = useState(false); const [selected, setSelected] = useState<FlightEvent>();
  const [filters, setFilters] = useState(() => new URLSearchParams(location.search));
  const [window] = useState(() => boundedWindow());
  const params = { limit: 500, source: "opensky", aircraft_id: filters.get("aircraft") || undefined, airport_code: filters.get("airport") || undefined, enrichment_status: filters.get("status") || undefined };
  const path = `/api/v1/events/map?${window}&${queryString(params)}`;
  const result = useApi((signal) => api.collection<FlightEvent>(path, signal), refresh.live, paused, path);
  const coveragePath = `/api/v1/coverage/regions?${window}`;
  const coverage = useApi((signal) => api.collection<RegionalCoverage>(coveragePath, signal), refresh.live, paused, coveragePath);
  const events = result.data?.data || [];
  const regions = coverage.data?.data || [];
  const limitedRegions = regions.filter((region) => region.observation_status !== "OBSERVED");
  const count = (predicate: (event: FlightEvent) => boolean) => events.filter(predicate).length;
  const matched = count((event) => event.airport_match_status === "MATCHED");
  const referenceUnavailable = count((event) => event.airport_match_status === "REFERENCE_UNAVAILABLE");
  const matchEligible = events.length - referenceUnavailable;
  const update = (key: string, value: string) => {
    const next = new URLSearchParams(filters); value ? next.set(key, value) : next.delete(key);
    history.replaceState(null, "", `${location.pathname}?${next}`); setFilters(next);
  };
  return <section><PageHead eyebrow="Bounded live window" title="Live operations" text="Recent aircraft tracks projected onto a navigable world map. Select a latest position for rule and enrichment evidence." />
    <div className="toolbar">
      <label>Aircraft<input value={filters.get("aircraft") || ""} onChange={(e) => update("aircraft", e.target.value)} /></label>
      <label>Airport<input value={filters.get("airport") || ""} onChange={(e) => update("airport", e.target.value)} /></label>
      <label>Enrichment<select value={filters.get("status") || ""} onChange={(e) => update("status", e.target.value)}><option value="">All</option><option>SUCCESS</option><option>NOT_REQUIRED</option><option>TIMEOUT</option><option>PROVIDER_ERROR</option></select></label>
      <button className="action" onClick={() => setPaused(!paused)}>{paused ? "Resume refresh" : "Pause refresh"}</button>
      <div className={`refresh-strip ${paused ? "paused" : ""}`} role="status" aria-live="polite">
        <span className="refresh-state"><i /><b>{paused ? "Auto-refresh paused" : "Auto-refresh active"}</b></span>
        <span><small>OpenSky source poll</small><b>Every {cadence(sourcePollMs)}</b></span>
        <span><small>Dashboard query</small><b>Every {cadence(refresh.live)}</b></span>
        <span><small>Last successful response</small><b>{utcClock(result.lastUpdatedAt)} UTC</b></span>
      </div>
    </div>
    <State loading={result.loading} error={result.error} empty={result.data?.data.length === 0} />
    <div className="metrics compact">
      <Metric label="Aircraft in view" value={number(events.length)} />
      <Metric label="Weather required" value={number(count((event) => !!event.weather_enrichment_required))} />
      <Metric label="Weather successful" value={number(count((event) => event.weather_enrichment_status === "SUCCESS"))} />
      <Metric label="Not required" value={number(count((event) => event.weather_enrichment_status === "NOT_REQUIRED"))} />
      <Metric label="Airport match rate" value={matchEligible ? percent(100 * matched / matchEligible) : "Unknown"} note={`${number(matched)} matched · ${number(referenceUnavailable)} lacked reference`} />
      <Metric label="Provider failures" value={number(count((event) => !!event.weather_enrichment_status && !["SUCCESS", "NOT_REQUIRED"].includes(event.weather_enrichment_status)))} />
    </div>
    <div className="map-layout"><WorldMap events={events} onSelect={setSelected} limitedRegions={limitedRegions} />
      <aside className="detail" aria-live="polite"><p className="eyebrow">Event detail</p>{selected ? <>
        <h2>{selected.callsign || selected.aircraft_id}</h2>
        <dl><Field term="Aircraft" value={selected.aircraft_id} /><Field term="Altitude" value={`${number(selected.altitude_feet)} ft`} />
          <Field term="Airport" value={selected.nearest_airport_code || "No match"} /><Field term="Distance" value={`${number(selected.nearest_airport_distance_km, 1)} km`} />
          <Field term="Weather" value={selected.weather_enrichment_status || "Unknown"} /><Field term="Wind" value={`${number(selected.wind_speed, 1)} m/s`} />
          <Field term="Classification" value={selected.rule_reason || "Not recorded"} /><Field term="Event UTC" value={timestamp(selected.event_time)} /></dl>
        <button className="link-button" onClick={() => { location.hash = "Event trace"; sessionStorage.setItem("traceEvent", selected.event_id); }}>Open event trace →</button>
      </> : <p>Select a plotted aircraft to inspect recorded evidence.</p>}</aside>
    </div>
    <div className="legend" aria-label="Aircraft marker legend">
      <span><i className="legend-dot normal" />Weather not required</span>
      <span><i className="legend-dot required" />Weather enrichment required</span>
      <span><i className="legend-dot failure" />Weather enrichment failed</span>
      <span><i className="legend-dot stale" />Dashed ring: stale position</span>
    </div>
    <section className="coverage-panel" aria-labelledby="coverage-title">
      <div><p className="eyebrow">Source visibility</p><h2 id="coverage-title">Regional OpenSky observations</h2>
        <p>Counts reflect observed aircraft, not total flights operating in a region.</p></div>
      <div className="coverage-regions">
        {regions.map((region) => <article className={`coverage-region ${region.observation_status.toLowerCase()}`} key={region.region}>
          <span>{region.region.replaceAll("_", " ")}</span><strong>{number(region.aircraft_count)}</strong>
          <small>{region.observation_status.replaceAll("_", " ")}</small>
        </article>)}
      </div>
    </section>
    {referenceUnavailable > 0 && <div className="notice neutral"><b>Airport reference coverage:</b> {number(referenceUnavailable)} events arrived before the reference grid was available. The match rate above excludes those ineligible events; unmatched events still respect the configured 250 km maximum distance.</div>}
  </section>;
}

function Field({ term, value }: { term: string; value: string }) { return <><dt>{term}</dt><dd>{value}</dd></>; }

function AlertsPage() {
  const [offset, setOffset] = useState(0); const limit = 25;
  const [window] = useState(() => boundedWindow());
  const path = `/api/v1/alerts?${window}&limit=${limit}&offset=${offset}`;
  const result = useApi((signal) => api.collection<Alert>(path, signal), refresh.overview, false, path);
  const rows = result.data?.data || [];
  return <section><PageHead eyebrow="Demonstration classifications" title="Current alerts" text="Rule-based operational signals. These are not certified aviation-safety decisions." />
    <div className="notice">For operational demonstration only · Validate against authoritative aviation systems.</div>
    <State loading={result.loading} error={result.error} empty={!result.data?.data.length} />
    <div className="metrics compact">
      <Metric label="Alerts on page" value={number(rows.length)} />
      <Metric label="Low altitude" value={number(rows.filter((item) => (item.altitude_feet || 0) < 5000).length)} />
      <Metric label="Airport gap" value={number(rows.filter((item) => item.alert_class === "NO_AIRPORT_MATCH").length)} />
      <Metric label="High wind" value={number(rows.filter((item) => item.alert_class === "LOW_ALTITUDE_HIGH_WIND").length)} />
      <Metric label="Weather failure" value={number(rows.filter((item) => item.alert_class === "WEATHER_ENRICHMENT_FAILURE").length)} />
      <Metric label="Successful weather" value={number(rows.filter((item) => item.weather_enrichment_status === "SUCCESS").length)} />
    </div>
    <div className="table-wrap"><table><thead><tr><th>Aircraft</th><th>Event UTC</th><th>Altitude</th><th>Airport</th><th>Distance</th><th>Wind</th><th>Class / reason</th><th>Weather</th></tr></thead>
      <tbody>{result.data?.data.map((item) => <tr key={`${item.event_id}-${item.alert_class}`}><td><b>{item.callsign || item.aircraft_id}</b><small>{item.aircraft_id}</small></td><td>{timestamp(item.event_time)}</td><td>{number(item.altitude_feet)} ft</td><td>{item.nearest_airport_code || "—"}</td><td>{number(item.nearest_airport_distance_km, 1)} km</td><td>{number(item.wind_speed, 1)} m/s</td><td><span className="tag alert">{item.alert_class}</span><small>{item.alert_reason || item.rule_reason}</small></td><td>{item.weather_enrichment_status || "Unknown"}</td></tr>)}</tbody>
    </table></div><Pager offset={offset} limit={limit} returned={result.data?.pagination?.returned || 0} onChange={setOffset} /></section>;
}

function Pager({ offset, limit, returned, onChange }: { offset: number; limit: number; returned: number; onChange: (value: number) => void }) {
  return <nav className="pager" aria-label="Results pages"><button disabled={!offset} onClick={() => onChange(Math.max(0, offset - limit))}>Previous</button><span>Rows {offset + 1}–{offset + returned}</span><button disabled={returned < limit} onClick={() => onChange(offset + limit)}>Next</button></nav>;
}

function HealthPage() {
  const result = useApi((signal) => api.object<Record<string, number>>("/api/v1/metrics/service", signal), refresh.health);
  const row = result.data?.data;
  const average = (total?: number, count?: number) => count ? duration((total || 0) / count) : "No samples";
  const success = row?.requests_total ? ((row.responses_200 || 0) / row.requests_total) * 100 : undefined;
  const cacheTotal = (row?.cache_hit || 0) + (row?.cache_miss || 0);
  return <section><PageHead eyebrow="Evidence, not inference" title="Pipeline health" text="Available service telemetry is shown directly. Infrastructure internals remain in Grafana." />
    <State loading={result.loading} error={result.error} />
    <div className="metrics compact">
      <Metric label="API requests" value={number(row?.requests_total)} />
      <Metric label="HTTP success" value={percent(success)} />
      <Metric label="Average API latency" value={average(row?.endpoint_latency_ms_total, row?.requests_total)} />
      <Metric label="Trino queries" value={number(row?.trino_queries)} />
      <Metric label="Average Trino latency" value={average(row?.trino_query_latency_ms_total, row?.trino_queries)} />
      <Metric label="Query timeouts" value={number(row?.trino_timeouts)} />
    </div><div className="health-grid">
      <article className="health-card"><span className="dot known" /><div><h3>API boundary</h3><p>{number(row?.active_connections)} active connections</p></div></article>
      <article className="health-card"><span className="dot known" /><div><h3>Query results</h3><p>{number(row?.trino_result_rows)} governed rows returned</p></div></article>
      <article className="health-card"><span className="dot known" /><div><h3>Cache effectiveness</h3><p>{cacheTotal ? percent(((row?.cache_hit || 0) / cacheTotal) * 100) : "No cache samples"}</p></div></article>
      <article className="health-card external"><span className="dot" /><div><h3>Infrastructure telemetry</h3><p>Kafka, Flink, Iceberg and host metrics remain available in Grafana.</p></div></article>
    </div></section>;
}

function Bars({ rows, valueKey, labelKey }: { rows: Record<string, unknown>[]; valueKey: string; labelKey: string }) {
  const max = Math.max(1, ...rows.map((row) => Number(row[valueKey]) || 0));
  return <div className="bars">{rows.slice(0, 24).map((row, index) => <div className="bar-row" key={index}><span>{String(row[labelKey] || "Unknown")}</span><i style={{ width: `${(Number(row[valueKey]) || 0) / max * 100}%` }} /><b>{number(Number(row[valueKey]) || 0)}</b></div>)}</div>;
}

function EnrichmentPage() {
  const [window] = useState(() => {
    const end = new Date(); const start = new Date(end.getTime() - 24 * 3600000);
    return queryString({ start: start.toISOString(), end: end.toISOString(), limit: 168 });
  });
  const result = useApi((signal) => api.collection<Record<string, unknown>>(`/api/v1/metrics/enrichment?${window}`, signal));
  const rows = result.data?.data || [];
  const sum = (key: string) => rows.reduce((total, row) => total + (Number(row[key]) || 0), 0);
  return <section><PageHead eyebrow="Provider boundary" title="Enrichment performance" text="Request volume, recovery, cache effectiveness, and latency from server-side hourly aggregates." />
    <State loading={result.loading} error={result.error} empty={!rows.length} /><div className="metrics">
      <Metric label="Required events" value={number(sum("enrichment_required_events"))} /><Metric label="API attempts" value={number(sum("request_attempts"))} />
      <Metric label="Successful" value={number(sum("successful_enrichments"))} /><Metric label="Failures" value={number(sum("failed_enrichments"))} />
      <Metric label="Retry recoveries" value={number(sum("retry_recoveries"))} /><Metric label="Cache hits" value={number(sum("cache_hits"))} />
    </div><div className="split"><article className="panel"><h2>Hourly success volume</h2><Bars rows={rows} valueKey="successful_enrichments" labelKey="event_hour" /></article>
      <article className="panel"><h2>Hourly p95 provider latency</h2><Bars rows={rows} valueKey="p95_latency_ms" labelKey="event_hour" /></article>
    </div></section>;
}

function QualityPage() {
  const result = useApi((signal) => api.object<Record<string, number | null>>("/api/v1/metrics/data-quality", signal));
  const fields = [["Governed records", "valid_enriched_records"], ["Invalid / quarantine", "invalid_records"], ["Late events", "late_records_unavailable"], ["Duplicates", "duplicate_records_unavailable"], ["Missing airport", "no_airport_matches"], ["Enrichment failures", "enrichment_failures"]];
  return <section><PageHead eyebrow="Contract integrity" title="Data quality" text="24-hour governed counts. Unknown means the pipeline does not persist that evidence yet." /><State loading={result.loading} error={result.error} />
    <div className="metrics">{fields.map(([label, key]) => <Metric key={key} label={label} value={number(result.data?.data[key])} note={key.endsWith("_unavailable") ? "Evidence not persisted to Iceberg" : undefined} />)}</div>
    <div className="notice neutral">Late and duplicate counts remain visible in Kafka/Flink telemetry but are not yet persisted in the analytical quality table.</div></section>;
}

function HistoricalPage() {
  const [days, setDays] = useState(30);
  const [end] = useState(() => new Date()); const start = new Date(end.getTime() - days * 86400000);
  const path = `/api/v1/airports/summary?${queryString({ start: start.toISOString(), end: end.toISOString(), limit: 500 })}`;
  const result = useApi((signal) => api.collection<Record<string, unknown>>(path, signal), 0, false, path);
  const rows = result.data?.data || [];
  const sum = (key: string) => rows.reduce((total, row) => total + (Number(row[key]) || 0), 0);
  const average = (key: string) => rows.length ? rows.reduce((total, row) => total + (Number(row[key]) || 0), 0) / rows.length : undefined;
  return <section><PageHead eyebrow="Server-side aggregation" title="Historical airport analysis" text="Bounded governed aggregates—never a browser download of an Iceberg table." />
    <div className="toolbar"><label>Date range<select value={days} onChange={(e) => setDays(Number(e.target.value))}><option value="7">7 days</option><option value="30">30 days</option><option value="90">90 days</option></select></label></div>
    <State loading={result.loading} error={result.error} empty={!rows.length} />
    <div className="metrics compact">
      <Metric label="Aggregated events" value={number(sum("event_count"))} />
      <Metric label="Low-altitude events" value={number(sum("low_altitude_events"))} />
      <Metric label="Airport-hour groups" value={number(rows.length)} />
      <Metric label="Average wind" value={average("average_wind_speed_mps") == null ? "Unknown" : `${number(average("average_wind_speed_mps"), 1)} m/s`} />
      <Metric label="Average airport distance" value={average("average_distance_km") == null ? "Unknown" : `${number(average("average_distance_km"), 1)} km`} />
      <Metric label="Average enrichment success" value={percent(average("enrichment_success_percentage"))} />
    </div><div className="split">
      <article className="panel"><h2>Low-altitude events by airport/hour</h2><Bars rows={rows} valueKey="low_altitude_events" labelKey="nearest_airport_code" /></article>
      <article className="panel"><h2>Event volume</h2><Bars rows={rows} valueKey="event_count" labelKey="event_date" /></article>
    </div><p className="footnote">Weather, enrichment success, and airport-distance aggregates are available in each returned row. Alert classification aggregates are not exposed by this endpoint.</p></section>;
}

function TracePage() {
  const [input, setInput] = useState(sessionStorage.getItem("traceEvent") || "");
  const [result, setResult] = useState<Collection<Trace>>(); const [loading, setLoading] = useState(false); const [error, setError] = useState("");
  const [window] = useState(() => boundedWindow());
  const recent = useApi((signal) => api.collection<FlightEvent>(`/api/v1/events/recent?${window}&limit=5`, signal));
  const submit = async (event: React.FormEvent) => {
    event.preventDefault();
    if (!/^[A-Za-z0-9:_-]{1,128}$/.test(input)) return;
    setLoading(true); setError("");
    try { setResult(await api.collection<Trace>(`/api/v1/events/${encodeURIComponent(input)}/trace`)); }
    catch (reason) { setError(reason instanceof Error ? reason.message : "Trace unavailable"); }
    finally { setLoading(false); }
  };
  return <section><PageHead eyebrow="Recorded lifecycle" title="Event trace" text="Only stages backed by persisted evidence are rendered." />
    <form className="trace-search" onSubmit={submit}><label htmlFor="event-id">Event ID</label><input id="event-id" required pattern="[A-Za-z0-9:_\-]{1,128}" value={input} onChange={(e) => setInput(e.target.value)} /><button className="action">Trace event</button></form>
    <div className="metrics compact trace-metrics">
      <Metric label="Recent candidates" value={number(recent.data?.data.length)} />
      <Metric label="Evidence stages" value={result ? number(result.data.length) : "Select event"} />
      <Metric label="Trace status" value={loading ? "Loading" : error ? "Not found" : result ? "Loaded" : "Ready"} />
    </div>
    {!result && <article className="panel trace-starters"><h2>Recent traceable events</h2><p>Select an event to populate its persisted lifecycle evidence.</p><div>
      {recent.data?.data.map((event) => <button key={event.event_id} onClick={() => setInput(event.event_id)}><b>{event.callsign || event.aircraft_id}</b><span>{timestamp(event.event_time)}</span><small>{event.event_id.slice(0, 18)}…</small></button>)}
    </div></article>}
    {(loading || error || result) && <State loading={loading} error={error} empty={!!result && !result.data.length} />}
    <ol className="timeline">{result?.data.map((item, index) => <li key={`${item.evidence_type}-${index}`}><time>{timestamp(item.evidence_time)}</time><div><span className="tag">{item.evidence_type}</span><h3>{item.status || "Status not recorded"}</h3>
      {item.rule_reason && <p>Rule: {item.rule_reason} · {item.rule_id} v{item.rule_version}</p>}{item.error_code && <p className="error-text">{item.error_code}: {item.error_message}</p>}
      <small>Pipeline {item.pipeline_version || "unknown"} · schema {item.schema_version ?? "unknown"}</small></div></li>)}</ol></section>;
}

export default function App() {
  const fromHash = decodeURIComponent(location.hash.slice(1)) as Page; const [page, setPage] = useState<Page>(pages.includes(fromHash) ? fromHash : "Overview");
  const [localTime, setLocalTime] = useState(false);
  useEffect(() => {
    const syncHash = () => {
      const next = decodeURIComponent(location.hash.slice(1)) as Page;
      if (pages.includes(next)) setPage(next);
    };
    addEventListener("hashchange", syncHash);
    return () => removeEventListener("hashchange", syncHash);
  }, []);
  document.documentElement.dataset.time = localTime ? "local" : "utc";
  const body = ({ "Overview": <OverviewPage />, "Live operations": <LivePage />, "Alerts": <AlertsPage />, "Pipeline health": <HealthPage />, "Enrichment": <EnrichmentPage />, "Data quality": <QualityPage />, "Historical": <HistoricalPage />, "Event trace": <TracePage /> }[page]);
  return <><a className="skip" href="#content">Skip to content</a><div className="shell"><aside className="sidebar"><div className="brand"><span>FI/10</span><b>Flight Interceptor</b><small>Operational evidence console</small></div>
    <nav aria-label="Dashboard pages">{pages.map((item) => <button key={item} aria-current={page === item ? "page" : undefined} onClick={() => { setPage(item); location.hash = item; }}>{item}</button>)}</nav>
    <div className="sidebar-foot"><span className="dot known" />FastAPI boundary<small>No direct lakehouse access</small></div></aside>
    <main id="content"><div className="topbar"><span>ON-PREMISES · UTC</span><label><input type="checkbox" checked={localTime} onChange={(e) => setLocalTime(e.target.checked)} /> Local timestamps</label></div>{body}</main></div></>;
}
