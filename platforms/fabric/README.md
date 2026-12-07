# Microsoft Fabric platform adapter

This directory contains Fabric-specific workspace items, deployment settings,
dbt integration, and validation. Shared POS Retail contracts and business logic
remain in `projects/pos_retail/` and `src/core/`.

## POS Retail workspace layout

```text
platforms/fabric/
  workspace_items/       # Connect the Fabric workspace Git folder here
  dbt/                   # Fabric Warehouse dbt project and profile template
  environments/          # Non-secret dev/test/prod settings
  pipelines/             # Fabric orchestration item definitions and notes
  terraform/             # Workspace access and RBAC configuration
  tests/                 # Fabric-specific validation and test guidance
```

`workspace_items/` uses Fabric's native Git item format. It contains a
read-only Spark environment check and the WWI ingestion notebook. The ingestion
notebook downloads a bounded sample from Microsoft's public Blob storage into
Lakehouse Files, then creates Bronze Delta tables. It uses ETags and a manifest
to avoid redownloading unchanged source files, and leaves existing Bronze
tables untouched on reruns.

Connect the Fabric development workspace to the `fabric` branch and set the Git
folder to `platforms/fabric/workspace_items`. Fabric item definitions are kept
in that folder so application code, dbt, Terraform, tests, and documentation do
not get mistaken for workspace items during Git synchronization.

## Local and remote validation

The local development container will pin the developer toolchain and provide
fast checks for shared Python transformations, contracts, and dbt parsing. A
local Spark or SQL engine is useful for deterministic unit tests, but it does
not emulate the Fabric control plane or Warehouse engine. Run Fabric-dependent
checks in the development workspace before promotion.

Do not put credentials in this repository. Use the VS Code sign-in for manual
development and protected GitHub environment secrets or workload identity for
automation. Do not target test or production data from local or pull request
checks.

## Promotion

Use the branch and release flow in `PLATFORM_BRANCHING.md`. The initial
`POS-RETAIL` workspace is development only. Add test and production workspaces
and promotion automation after the first read-only notebook sync succeeds.

## Current scope

The first executable Fabric data path is implemented, but it has not yet been
run against the development workspace. Create the development Lakehouse, sync
this branch, then use `platforms/fabric/scripts/run_notebook_job.py` to submit
the Spark notebook job with the workspace, notebook, and Lakehouse IDs. Warehouse
models, dbt checks, RBAC resources, and environment promotion are later increments.
