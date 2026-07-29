# On-Prem Orchestration Decision

Mirrors `platforms/aws/AWS_ORCHESTRATION_DECISION.md`'s own reasoning: that
doc explicitly cites "Same Spark Operator can run on GKE, AKS, on-prem K8s"
as a portability argument for choosing Kubernetes/Spark Operator over a
cloud-proprietary orchestrator. This is that argument's follow-through — a
real on-prem platform, not just a rationale line in another platform's doc.

## Division of labor: Terraform vs. Ansible

- **Terraform (`terraform/`)** — resource-centric. Provisions VMs on
  vSphere (`hashicorp/vsphere` provider) from an existing template/content
  library item: control-plane and worker nodes for a self-managed
  Kubernetes cluster. Declarative, stateful, matches how `platforms/aws/
  terraform/` already provisions EKS.
- **Ansible (`ansible/`)** — machine-centric. Configures each provisioned
  VM: OS packages, container runtime, `kubeadm init`/`kubeadm join`. Runs
  against the inventory Terraform generates as an output — **not** invoked
  by Terraform provisioners. `null_resource` + `local-exec`/`remote-exec`
  for orchestration is a documented Terraform anti-pattern (masks failures,
  leaks secrets into provisioner logs, couples two tools' failure domains).
  Terraform's job ends at "VMs exist with known IPs"; Ansible's job starts
  there, run as a separate, explicit step.

## "Works as if on cloud"

Once `kubeadm` forms a cluster from the Ansible-configured VMs, that
cluster is just Kubernetes — the same Spark Operator and K8s manifests
already used for AWS EKS (`platforms/aws/k8s/manifests/`) become deployable
against it with a different `kubeconfig`, not different pipeline code. The
portability comes from the Kubernetes API being the abstraction boundary,
not from anything on-prem-specific in the pipeline layer.

## What this repo's on-prem platform does NOT (yet) do

- **No storage-equivalent to S3.** AWS's S3 module has no on-prem parallel
  here yet — that's a real, separate decision (MinIO? NFS? a distributed
  filesystem?) or possibly out of scope entirely if the on-prem plan is
  Volumes/local storage. Deferred, not implemented, not guessed at.
- **No HA control plane.** First pass provisions a configurable-count node
  pool with a `role` (control_plane/worker) tag; a genuinely HA control
  plane (multiple control-plane nodes + a load balancer in front of the
  API server) is real additional design, not a checkbox — deferred.
- **No project workload deployment.** This platform gets a cluster to
  exist. Deploying any of the 9 projects' Spark jobs onto it is separate,
  later work, same sequencing already used for every other platform in
  this repo (infrastructure first, then workloads).

## Verification reality — read this before trusting anything here

**No vSphere credentials or live environment are available in this
session.** Every other platform touched this session (Databricks bundles,
live API calls for the Phase 4 projects) was verified against real,
authenticated infrastructure. This cannot be: Terraform config here is
verified only via `terraform validate`/`terraform fmt -check` (syntax and
internal type-correctness), and Ansible playbooks only via
`ansible-playbook --syntax-check` (or `ansible-lint` if available) — not
`terraform plan`, not `terraform apply`, not a real Ansible run against a
real host. Treat this as a structurally-sound starting point that has
**not** been proven to work, not as verified infrastructure.

## State backend

Defaults to local state (`terraform/environments/dev/terraform.tfstate` on
disk) because no on-prem remote backend (MinIO S3-compatible endpoint,
self-hosted Postgres, etc.) has been confirmed to exist. **This is
explicitly called out, not silently accepted**: local state must not be
used once more than one person touches this, or before anything here is
applied against real infrastructure. Move to a real backend (MinIO via the
`s3` backend type pointed at its S3-compatible API, or the `pg` backend
against a self-hosted Postgres instance) as one of the first follow-ups,
not an afterthought.
