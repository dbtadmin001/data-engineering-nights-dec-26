# Engineering Guardrails

These instructions apply to this repository and every project below it. Treat any
running, healthy stack as protected infrastructure, including local development,
demonstration, and interview environments.

## Prime Directive: Preserve Proven Working State

- Do not break, replace, rebuild, recreate, or tear down a working service merely
  to add a feature, change application code, update documentation, or run tests.
- Prefer additive, backward-compatible changes. A new feature must not disturb a
  proven pipeline, dashboard, database, image, container, network, or volume.
- A source-code change is not authorization to activate it by rebuilding or
  replacing the live stack.
- Keep the last known-good image, configuration, and data available until the
  candidate change has passed its checks and the user has accepted the cutover.

## Prohibited Docker and Infrastructure Actions

Unless the user explicitly requests the exact lifecycle action, do not run:

- `docker compose down`, `docker compose rm`, `docker rm`, image removal, system or
  builder pruning, volume removal, or network removal.
- Broad `docker compose build`, `docker compose up --build`, `--force-recreate`, or
  commands that can recreate multiple healthy services.
- A build that overwrites the tag used by a currently working container, including
  an active `latest` tag.
- A whole-stack restart when only one service, process, DAG, or configuration is in
  scope.

Never delete or reinitialize PostgreSQL, MinIO/Iceberg, Airflow, lineage, or other
persistent volumes as a troubleshooting shortcut.

## Required Change Workflow

Before a change that could affect a running stack:

1. Inspect and record the current service health, container image IDs/digests,
   relevant running pipeline state, and affected endpoints.
2. Identify the smallest affected component and whether the change is source-only,
   bind-mounted/hot-reloadable, process-restart-only, image-build-required, or a
   schema/data migration.
3. Validate source, configuration, DAG parsing, SQL/dbt compilation, and unit tests
   without mutating the live stack whenever possible.
4. If an image is genuinely required, build a uniquely tagged candidate alongside
   the known-good image. Do not retag or remove the known-good image.
5. Test the candidate in isolation or in a separate Compose project/profile with
   separate ports and volumes. Do not point candidate write tests at production
   data stores.
6. Present the impact, evidence, rollback target, expected downtime, and exact
   service to be changed before any cutover that replaces a healthy service.
7. Cut over only the affected service. Verify its health, dependencies, pipeline
   behavior, and user-facing endpoint immediately.
8. Roll back to the recorded image/configuration if verification fails. Do not
   continue changing unrelated components in an unhealthy environment.

## Safe Runtime Operations

- For starting missing services, use targeted `docker compose up -d --no-recreate
  <service>` so already-running containers are left untouched.
- Prefer bind mounts, application reloads, DAG refreshes, targeted process restarts,
  or feature flags when those mechanisms are supported.
- A targeted restart is allowed only when the affected service cannot reload the
  change and a restart will not recreate it. State that the restart is required and
  why.
- If Compose detects a configuration or image change that would recreate a healthy
  container, stop and report it instead of accepting the recreation implicitly.
- Do not manually rerun an end-to-end pipeline until DAG parsing, task-level tests,
  dependencies, schemas, and write-safety checks pass.

## Data and Pipeline Protection

- All writes and migrations must be idempotent, bounded, and tested against a
  disposable or explicitly designated test target first.
- Preserve watermarks, checkpoints, Iceberg metadata, database state, Airflow
  history/logs, and generated dbt artifacts across feature changes.
- Never use pipeline success from an older run as proof for modified code. Validate
  the changed path while leaving unrelated successful paths untouched.
- Do not run destructive backfills, full refreshes, table replacements, or schema
  resets without explicit user direction and a documented recovery path.

## Scope and Communication

- Diagnose first. Do not turn a feature request into an infrastructure upgrade,
  dependency refresh, base-image change, or stack replacement unless that work is
  demonstrably required.
- Clearly distinguish: source changes completed, live changes activated, services
  restarted, images built, containers recreated, migrations applied, and pipelines
  run. Never imply one when only another occurred.
- If activation requires a rebuild, recreation, downtime, or manual action, say so
  explicitly and leave the known-good system running until the user chooses the
  cutover.
- Report any unexpected service replacement, health regression, data discrepancy,
  or failed validation immediately and prioritize recovery before new work.

## Definition of Done for Live Changes

A live change is complete only when:

- Unaffected services retained their existing containers and image IDs.
- The affected service and its dependencies are healthy.
- Relevant unit, integration, and pipeline checks pass.
- User-facing endpoints return expected data.
- Logs and run identifiers are captured.
- The previous known-good image/configuration remains available for rollback.

