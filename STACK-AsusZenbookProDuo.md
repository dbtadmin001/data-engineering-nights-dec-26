# Development stack

What's installed where, and why — so "is X available?" has one place to check
instead of needing to read every Dockerfile/compose service by hand.

## `ci` service (`docker compose run --rm ci`, and GitHub Actions)

Built from the `base` stage of `.devcontainer/Dockerfile`. Deliberately lean —
lint/compile/structure checks only, no Spark runtime.

- Python 3.11 (`python:3.11-slim`, digest-pinned)
- `requirements-dev.txt`: PyYAML, pytest, pytest-cov, and ruff. Cloud-specific dbt tooling lives in `requirements-cloud.txt`.
- Runs `scripts/local_ci.sh`: `python -m compileall`, `ruff check`,
  `pytest tests/unit` (currently one placeholder test —
  `tests/unit/test_transformations.py`), and a project-structure validator
  (`tests/test_project_structure.py`)
- **Does not execute Spark transformation logic.** `tests/integration/`,
  `tests/contracts/`, and `tests/parity/` exist but are empty (`.gitkeep`
  only) — real behavioral tests against Spark don't exist yet.

## `dev` service (VS Code Dev Containers, or `docker compose run --rm dev`)

Built from the `dev` stage, which extends `base`. This is what VS Code opens
by default (`devcontainer.json` → `"service": "dev"`).

Adds:
- `default-jdk-headless` (PySpark requires a JVM; not in the `ci` image)
- `pyspark==3.5.3` + `delta-spark==3.2.0` — version-matched pair (Delta
  3.2.x targets Spark 3.5.x)
- `jupyterlab==4.2.5` + `ipykernel==6.29.5`
- VS Code extension `ms-toolsai.jupyter`, alongside the existing
  `ms-python.python` / `charliermarsh.ruff`

This is enough to open a notebook in VS Code, get a local Spark session
(`SparkSession.builder.getOrCreate()`), and run Bronze/Silver/Gold
transformations against fixture data before anything touches a real
Databricks/AWS/Fabric workspace. `projects/pos_inventory_analytics/tests/fixtures/`
is the only project with real fixture data checked in today — a natural
starting point when validating this setup, and a pattern worth copying for
the other 6 migrated projects' Step 8 test work.

Port `8888` is exposed for standalone `jupyter lab` if you want a
browser-based session instead of driving notebooks through VS Code directly.

## Deliberately not installed — add only when a project actually needs it

Kafka, Flink, and Iceberg are **not** in either image right now, for the same
reason dbt is scoped to Databricks-only and Kubernetes tooling is scoped to
`platforms/aws/`: nothing in this repo currently uses them; adding them
speculatively would just be unused surface area to maintain.

- **Kafka**: would matter for the realtime multi-source projects
  (`chess_grandmaster`, `flight_ops_intelligence`, `seismic_risk_monitor` —
  all three built and shipped as simple poll-and-append/MERGE pipelines,
  `retail_ops_360` not started) *if* any of them end up simulating
  message-bus ingestion locally. None do today — all three built so far
  poll a REST/GeoJSON feed directly. [Redpanda](https://redpanda.com/) is a
  low-footprint, Kafka-API-compatible option for that as an *optional*
  compose service — add it, plus `confluent-kafka`/`kafka-python` in a
  project-specific requirements file (not here), once a real project needs
  it. Not added speculatively.
- **Flink**: explicitly not added without a confirmed use case. The realtime
  sources actually in scope (Lichess/chess.com, OpenSky, Open-Meteo, USGS)
  are polling/streaming-friendly REST or NDJSON feeds — Spark Structured
  Streaming (already this repo's standard) likely covers them without a
  second streaming engine. Don't add `pyflink` without confirming Spark
  Structured Streaming genuinely can't express what's needed first.
- **Iceberg**: relevant specifically to the **AWS** adapter (Glue Catalog +
  `pyiceberg` or Spark's Iceberg connector), as the open-table-format
  counterpart to Delta on Databricks — not a replacement for Delta on
  Databricks itself. Scope it to `platforms/aws/` (its own requirements
  file) when AWS-adapter Spark code is actually being developed locally, the
  same way Kubernetes tooling is scoped there today.

## Ansible (on-prem platform only)

`ansible-core` is **not** in either image — it's scoped to
`platforms/onprem/` via its own `requirements-ansible.txt`, same pattern as
Kafka/Iceberg above. Ansible does not support native Windows as a control
node (`os.get_blocking` doesn't exist there); install and run it inside the
`dev` devcontainer service, never on the host directly. See
`platforms/onprem/README.md`.

## Updating the pinned base image

`.devcontainer/Dockerfile`'s digest is `python:3.11-slim`'s current digest as
of this write-up (verified via `docker pull python:3.11-slim` +
`docker inspect`). Re-run `scripts/update_base_image.sh` to refresh it later.
