# Iteration 10 — JavaScript Operational Dashboard

## Outcome

Iteration 10 adds a responsive React and TypeScript operations console. It uses
FastAPI exclusively: browser code contains no Trino, Iceberg, MinIO, Kafka, or
provider connection details. Production Nginx proxies same-origin `/api`
requests to `flight-query-api`.

## Pages and API dependencies

| Page | FastAPI endpoints |
|---|---|
| Overview | `/overview`, `/alerts` |
| Live operations | `/events/recent` |
| Alerts | `/alerts` |
| Pipeline health | `/metrics/service` |
| Enrichment | `/metrics/enrichment` |
| Data quality | `/metrics/data-quality` |
| Historical | `/airports/summary` |
| Event trace | `/events/{event_id}/trace` |

The coordinate plot intentionally has no external tile provider. It shows a
bounded maximum of 500 recent positioned events, uses accessible status colors,
supports keyboard selection, and avoids an Internet dependency. This is an
operational coordinate view, not a certified navigation chart.

Infrastructure states not supplied by FastAPI—Kafka rate/lag, Flink throughput,
checkpoints/backpressure, active async requests, and Iceberg commits—are marked
`Unknown`. They are never inferred from unrelated metrics.

## Development

```powershell
cd projects/flight_ops_intelligence/dashboard
npm ci
$env:VITE_FLIGHT_API_URL="http://localhost:18000"
npm run dev
```

Only variables prefixed with `VITE_` enter browser code. Do not place secrets in
them. Supported values are documented in `.env.example`:

- `VITE_FLIGHT_API_URL`
- `VITE_API_TIMEOUT_MS`
- `VITE_OVERVIEW_REFRESH_MS`
- `VITE_LIVE_REFRESH_MS`
- `VITE_HEALTH_REFRESH_MS`

Refresh intervals are clamped to at least five seconds. Overview refreshes every
30 seconds, live events and pipeline health every 15 seconds by default.
Historical data refreshes only when its bounded date range changes; traces load
on demand. Requests are cancelled on page teardown, have a ten-second timeout,
and retry safe GETs once only for transient network or 502–504 responses.

## Production and on-premises deployment

```powershell
docker compose --profile flight-integration --profile flight-lakehouse up -d --build
curl http://localhost:15173/healthz
```

The multi-stage image uses `npm ci`, creates a static production bundle, and
serves it from unprivileged Nginx on port 8080. The Compose host port is 15173.
The filesystem is read-only with dedicated Nginx tmpfs mounts.

Nginx provides a same-origin API proxy, immutable caching for content-hashed
assets, no-cache HTML, request timeouts, CSP, frame denial, MIME-sniffing
protection, referrer policy, and a health endpoint.

## Status and alert semantics

- `normal`: enrichment is not required and the event is current.
- `required`: recorded rule metadata requires enrichment.
- `failure`: enrichment has a non-success terminal/intermediate status.
- `stale`: event timestamp exceeds the ten-minute display threshold.
- `unknown`: the API does not provide evidence for the requested condition.

Alerts are conspicuously described as demonstration rule classifications, not
certified aviation-safety decisions. Rule and provider reasons are displayed
verbatim as data, never rendered as HTML.

## Accessibility and performance

The application provides a skip link, semantic headings, labeled filters,
keyboard-operable navigation and map points, visible focus treatment, live
loading/error regions, high-contrast status encodings, reduced-motion support,
and a UTC/local-time toggle.

The coordinate plot does not currently offer geographic shapes, zoom/pan, or
screen-reader spatial narration. Status is conveyed by both text and color.
Rendering is capped at 500 points; a future high-volume version should use
server-side viewport queries and canvas/WebGL clustering.

## Tests

```powershell
npm test
npm run build
npm run test:e2e
npm audit --audit-level=high
```

Unit/component tests cover formatting, status mapping, encoded filters,
overview reconciliation, explicit unknown health, event filtering/selection,
and alert labels. Playwright intercepts FastAPI calls with deterministic
responses to verify loading, filtering, detail selection, and degraded API
behavior without creating uncontrolled refresh traffic.

## Troubleshooting

- `API degraded`: confirm `flight-query-api` readiness and Nginx `/api` proxy
  connectivity.
- Empty map: verify the selected window contains latitude/longitude values.
- Unknown pipeline metric: the current FastAPI contract does not expose it.
- CSP error in development: use the Vite development origin allowed by FastAPI
  CORS; production uses the same-origin Nginx proxy.
- Stale warning: compare the API `data_through` timestamp with upstream Flink
  and Iceberg evidence.

## Iteration boundary

No cloud hosting, authentication system, direct lakehouse query, or Iteration 11
hardening work is included.
