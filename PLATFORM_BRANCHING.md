# Platform branches and promotion

## Branch layout

Keep one shared `main` branch and one long-lived integration branch per platform:

| Branch | Scope | Development target |
| --- | --- | --- |
| `main` | Shared contracts, project logic, and reviewed platform releases | No direct workspace connection |
| `fabric` | Fabric adapter and Fabric item definitions | Fabric development workspace |
| `databricks` | Databricks adapter and bundle definitions | Databricks development workspace |
| `aws` | AWS adapter and infrastructure definitions | AWS development environment |
| `onprem` | On-prem adapter and infrastructure definitions | On-prem development environment |

Platform-specific implementation belongs under `platforms/<platform>/`. Shared
business rules, contracts, and project documentation stay in the shared project
paths. A platform branch must not become a copy of the whole repository with
platform-independent changes made only there.

## Change and release flow

1. Create a short-lived branch from the relevant platform branch, for example
   `feature/fabric/pos-retail-dbt-tests`.
2. Open a pull request into that platform branch. Require the platform checks to
   pass and review the affected platform adapter and shared contracts.
3. Connect only the platform development workspace to its platform branch. Sync
   reviewed changes to that workspace and run its integration checks there.
4. Promote the validated development state to test, then production, using the
   platform's promotion mechanism. Require approval before production.
5. Merge the released platform change into `main` through a pull request, then
   bring relevant shared changes from `main` back into the platform branches.

Record the source commit for each deployment. A retry or promotion to the next
stage must use the same reviewed commit. Keep test and production credentials,
workspace identifiers, data targets, and approvals separate from development.

## Platform promotion mechanisms

- **Fabric:** Fabric Git integration for development, then Fabric deployment
  pipeline stages or a GitHub Actions release using `fabric-cicd` for test and
  production. Keep item definitions and environment-specific values separate.
- **Databricks:** Declarative Automation Bundles with distinct development,
  test, and production targets.
- **AWS:** Terraform for infrastructure and the selected deployment workflow for
  data workloads; use isolated accounts or environments for test and production.
- **On-prem:** Terraform for provisioned infrastructure and targeted Ansible or
  workload deployment for each environment.

This file defines the intended branch contract. Branch protection rules,
required checks, environment approvals, and deployment workflows are configured
separately after the repository has been initialized on GitHub.
