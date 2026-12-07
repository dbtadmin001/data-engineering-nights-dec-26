# Iteration 11 — Observability, Load Testing and Failure Drills

Iteration 11 establishes the operational test harness and centralized
observability configuration. See `observability/ARCHITECTURE.md`,
`LOAD_AND_CAPACITY.md`, `FAILURE_DRILLS.md`, and `RUNBOOKS.md`.

The deployed stack could not be started because Docker registry TLS handshakes
failed. Therefore capacity, destructive drills, checkpoint restoration, and
zero-loss reconciliation remain unverified. Iteration 11 is **Amber / evidence
incomplete**, despite the version-controlled tooling and fast tests.

Start the complete environment:

```powershell
docker compose --profile flight-integration --profile flight-lakehouse `
  --profile flight-observability --profile flight-load up -d --build
```

- Grafana: `http://localhost:13000`
- Prometheus: `http://localhost:19090`
- Mock weather: `http://localhost:18090/health`
- API Prometheus metrics: `http://localhost:18000/metrics`

Load and destructive drills are manual/dedicated-environment jobs. Fast load
tool tests belong in normal CI:

```powershell
python -m pytest projects/flight_ops_intelligence/tests_iteration11 -q
```
