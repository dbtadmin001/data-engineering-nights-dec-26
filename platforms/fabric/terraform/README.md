# Fabric Terraform and RBAC

Terraform will manage Fabric workspace role assignments using Entra security
groups and, where available, a deployment identity. It will not manage user
passwords. Keep tenant, principal, workspace, and capacity identifiers in
environment-specific inputs; keep credentials in a secret store or CI identity.

The provider documents limitations around trial capacity. The current workspace
is on a trial, so validate which read and role-assignment operations are
supported before applying configuration. Start with a reviewed plan against the
existing development workspace. Do not create, delete, or replace the workspace
as part of the first data-workflow change.

RBAC policy will distinguish development contributors from test/production
viewers and release identities. Store Terraform state remotely with access
controls before using it for shared or production resources.
