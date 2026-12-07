# Installation, Deployment, Upgrade and Rollback

## Release identity

Use one immutable identifier, preferably `vMAJOR.MINOR.PATCH+<git-sha>`, for the
release archive, custom image tags, `FLIGHT_RELEASE_VERSION`, infrastructure
configuration and pipeline metadata. Never deploy `latest`.

## Workflow

1. Review prerequisites, ownership and network matrix.
2. Export secrets from the approved secret source.
3. Run `scripts/onprem_validate.ps1`.
4. Run Terraform formatting, init, validate and reviewed plan.
5. Apply only after approval; preserve the plan file and state backup.
6. Run Ansible syntax and check mode, then the tagged deployment.
7. Bootstrap topics/schema/views through their idempotent initializers.
8. Wait on health/readiness—not fixed sleeps.
9. Run fast, integration, API and dashboard smoke tests.
10. Record release, image digests, configuration hashes and outcomes.

Terraform remains local-state by default for learning use. Store the state with
mode `0600` and encrypted/versioned off-host backup. A shared environment must
standardize an approved locking backend before concurrent administration.

```powershell
cd platforms/onprem/terraform/environments/dev
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
terraform plan -out onprem-dev.tfplan
terraform show onprem-dev.tfplan
```

```bash
cd platforms/onprem/ansible
ansible-playbook -i inventory/dev.ini playbooks/site.yml --syntax-check
ansible-playbook -i inventory/dev.ini playbooks/site.yml --check --diff --ask-vault-pass
ansible-playbook -i inventory/dev.ini playbooks/site.yml --tags flight-platform --ask-vault-pass
```

Configuration-only updates use `--tags configuration`. Application-only
updates provide a new release archive/version and use `--tags application`.
Infrastructure updates require a reviewed Terraform plan.

Development teardown is deliberately verbose:

```powershell
$confirmation = Read-Host "Type DESTROY-DEV-FLIGHT"
if ($confirmation -ne "DESTROY-DEV-FLIGHT") { throw "Cancelled" }
docker compose --profile flight-integration --profile flight-lakehouse `
  --profile flight-observability down
```

Do not add `-v` unless persistent-volume deletion is independently approved.

## Migration order

1. Additive Kafka/schema contract and dual-read compatibility.
2. Additive Iceberg columns with defaults/nullability.
3. Deploy Flink readers/writers compatible with old and new records.
4. Update Trino views.
5. Release backward-compatible FastAPI contract.
6. Release dashboard.
7. Retire compatibility only after retention/replay windows expire.

Breaking changes require a versioned topic or `/api/v2`, a compatibility
window, isolated validation and documented rollback. Iceberg field IDs must
remain stable.

## Stateful Flink upgrade

1. Record job IDs, operator UIDs, offsets, checkpoint and Iceberg snapshot.
2. Trigger a durable savepoint outside ephemeral checkpoint storage.
3. Stop with savepoint; verify the savepoint is complete.
4. Confirm stable operator UIDs and serializer/state compatibility.
5. Deploy the immutable job artifact and restore explicitly from savepoint.
6. Verify offsets, watermark, deduplication state and two checkpoints.
7. Verify Iceberg commits and reconcile event IDs.
8. Roll back the artifact and restore the same compatible savepoint if needed.

The current PyFlink jobs do not consistently assign explicit stable operator
UIDs, so savepoint upgrade validation remains incomplete. Do not perform a
state-schema-changing upgrade until that is fixed and tested.

## Web/API rollback

Move `/opt/global-flight-interceptor/current` to the previous immutable release,
run Compose validation, redeploy API/dashboard, and verify health, readiness,
OpenAPI compatibility and one trace. Do not roll back the dashboard across a
breaking API contract.
