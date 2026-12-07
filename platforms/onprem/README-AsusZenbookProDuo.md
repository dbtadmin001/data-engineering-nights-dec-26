# On-premises deployment baseline

The Compose topology is suitable for a development or demonstration environment, not an unattended production deployment by itself. Production deployment requires immutable images in an internal registry, TLS termination and certificate rotation, centralized secrets, network segmentation, backup/restore drills, RBAC, vulnerability scanning, and an approved rollback runbook.

## Operator sequence

1. Restore the full source tree from the authoritative Git remote.
2. Copy `.env.example` to `.env` and obtain secrets from the approved secret manager.
3. Run `./scripts/onprem-preflight.ps1 -Environment test`.
4. Build and test a commit-SHA-tagged release image in CI.
5. Deploy the immutable release to a non-production environment, run contract and integration checks, then promote the same image digest.

Never use development defaults or `latest` tags in a production environment.

## Local demonstration

With Docker Engine running:

```powershell
.\scripts\onprem-preflight.ps1 -Environment test
docker compose up -d
docker compose --profile tools run --rm ci
```

The producer and processor are bounded demonstration jobs: they exit successfully after producing and persisting the configured event set. The long-running services are available on localhost only:

- API: `http://localhost:18000/api/v1/health`
- API events: `http://localhost:18000/api/v1/events`
- Dashboard: `http://localhost:15173`
- MinIO console: `http://localhost:19001`
- Prometheus: `http://localhost:19090`

The bounded `dbt` service runs `dbt build` after processing completes. Inspect it with `docker compose logs dbt`; query its persisted DuckDB file from the `dbt-data` volume or rerun it with `docker compose run --rm dbt`.

Stop the local stack with `docker compose down`. Add `-v` only when intentionally deleting the local object-store volume.
