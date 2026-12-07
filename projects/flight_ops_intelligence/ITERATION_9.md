# Iteration 9 — FastAPI Query and Event-Trace Service

## Outcome

Iteration 9 adds a read-only FastAPI boundary over the governed Trino analytics
views. It does not query Iceberg tables directly, run stream processing, call
external providers, or implement a dashboard.

The container runs as the restricted `flight_api` Trino principal. Trino access
rules permit that principal to select analytics views only. The
`event_evidence` view is `SECURITY DEFINER`, allowing trace reconstruction
without granting the service direct source-table access.

## API

All routes are under `/api/v1`:

| Route | Purpose |
|---|---|
| `GET /health` | Process liveness; does not query Trino |
| `GET /ready` | Dependency readiness using a bounded Trino query |
| `GET /overview` | Current operational overview |
| `GET /events/recent` | Filtered, paginated recent event summaries |
| `GET /alerts` | Filtered operational alerts |
| `GET /metrics/enrichment` | Hourly enrichment performance |
| `GET /metrics/data-quality` | Quarantine and failure summary |
| `GET /airports/summary` | Historical nearest-airport aggregates |
| `GET /events/{event_id}/trace` | Ordered evidence for one event |
| `GET /filters` | Supported enums, bounds, and units |
| `GET /metrics/service` | API/cache/Trino client counters |

Interactive OpenAPI is available at `/docs`; the machine-readable contract is
at `/openapi.json`.

Collection responses contain `data`, `meta`, and `pagination`. Metadata includes
UTC `generated_at`, `data_through` when exposed by the governed view, and
`cache_status`. Units are explicit in `/filters`; event timestamps remain UTC.

## Query and resource controls

- SQL is selected from fixed repository methods. Optional predicates are chosen
  by server code and all user values use Trino DB-API parameter binding.
- There is no arbitrary SQL or source-table endpoint.
- Time ranges, page sizes, offsets, identifiers, enums, result rows, request
  bytes, and request rate are bounded.
- A semaphore caps concurrent Trino connections. Query and socket timeouts are
  configured. On timeout, the cursor is cancelled and closed.
- Small in-process TTL caches protect aggregate and trace queries. Cache state is
  returned to clients. This cache is intentionally per replica and disposable.
- Liveness is independent of Trino; readiness fails closed when Trino cannot
  answer.

## Configuration

Copy `.env.example` and set environment-specific values. Important variables:

| Variable | Default | Meaning |
|---|---:|---|
| `FLIGHT_ENVIRONMENT` | `dev` | Environment name |
| `TRINO_HOST` | `flight-trino` | Trino coordinator |
| `TRINO_PORT` | `8080` | Trino port inside compose |
| `TRINO_API_USER` | `flight_api` | Restricted query identity |
| `TRINO_QUERY_TIMEOUT_SECONDS` | `30` | Connection/request timeout |
| `TRINO_MAX_CONNECTIONS` | `8` | Concurrent Trino query bound |
| `FLIGHT_API_MAX_PAGE_SIZE` | `500` | Event/alert page cap |
| `FLIGHT_API_MAX_RANGE_DAYS` | `31` | Filter time-range cap |
| `FLIGHT_API_CORS_ORIGINS` | local dev origin | Explicit comma-separated origins |
| `FLIGHT_API_RATE_LIMIT_PER_MINUTE` | `120` | Per-client process-local limit |

Production configuration rejects wildcard or missing CORS origins. Secrets are
not required by Open-Meteo and are not exposed by this service. If Trino
authentication is enabled later, its secret must be injected at runtime rather
than committed.

## Run

```bash
docker compose --profile flight-lakehouse --profile flight-query up -d --build
curl http://localhost:18000/api/v1/health
curl http://localhost:18000/api/v1/ready
```

Local development:

```bash
python -m pip install -r projects/flight_ops_intelligence/requirements-api.txt
uvicorn projects.flight_ops_intelligence.api.app:app --reload --port 8000
```

## Validation

Fast tests use an injected repository double and verify route contracts,
validation, caching, errors, correlation IDs, and OpenAPI:

```bash
python -m pytest projects/flight_ops_intelligence/tests_iteration9 -q
python -m ruff check projects/flight_ops_intelligence/api \
  projects/flight_ops_intelligence/tests_iteration9
```

After the full compose stack is healthy, run the real Trino smoke test:

```bash
$env:RUN_FLIGHT_API_INTEGRATION="1"
$env:FLIGHT_API_URL="http://localhost:18000"
python -m pytest projects/flight_ops_intelligence/tests_integration/test_flight_api.py -q
```

The integration test is opt-in because it requires Kafka, Flink, Iceberg REST,
MinIO, Trino, the initialized views, and the API container.

## Error contract and operational notes

Errors have stable `code`, `message`, and `correlation_id` fields. Client input
failures return `INVALID_FILTER`; unavailable Trino returns
`TRINO_UNAVAILABLE`; cancelled deadlines return `QUERY_TIMEOUT`; missing traces
return `EVENT_NOT_FOUND`. The correlation ID is also emitted as the
`X-Correlation-ID` response header.

The built-in limiter and cache are appropriate for the single-node on-prem
iteration. A multi-replica deployment should place a shared gateway/rate
limiter in front and use a shared cache if cross-replica cache consistency is
needed.

## Iteration boundary

No JavaScript dashboard is included. A suitable Iteration 10 is a thin
read-only dashboard consuming only these versioned API contracts, with no
direct Trino access.
