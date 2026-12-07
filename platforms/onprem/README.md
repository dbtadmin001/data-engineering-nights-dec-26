# On-Prem Platform

VMware vSphere/ESXi. See `ONPREM_ORCHESTRATION_DECISION.md` for the full
architecture rationale, the Terraform/Ansible division of labor, and — most
importantly — the verification-reality section: **this has not been tested
against real vSphere infrastructure.** No credentials were available in the
session that built it. It's a structurally-validated starting point
(`terraform validate` passes against the installed `vmware/vsphere` provider
schema; Ansible YAML parses locally, while the current Windows Ansible CLI
cannot execute), not proven infrastructure.

## Application topology status

The single-host Compose application deployment has been removed from the
cluster bootstrap playbook. Development now uses one shared Flink session
cluster rather than one mini-cluster per logical stage. Production inventory
requires two data nodes and a distinct lightweight quorum node. Kubernetes
application manifests and three-voter control-plane joining remain explicit
release gates. See `projects/flight_ops_intelligence/operations/OPTIMIZED_TOPOLOGY.md`.

## Structure

```
terraform/
  modules/vm-pool/       # Provisions VMs from an existing template via vsphere_virtual_machine
  environments/dev/      # Composes vm-pool for a dev-sized cluster, renders the Ansible inventory
ansible/
  playbooks/site.yml     # Orchestrates: prep all nodes -> init control plane -> join workers
  roles/
    common/               # Swap off, kernel modules, sysctls (kubeadm node prerequisites)
    container-runtime/     # containerd with the systemd cgroup driver
    kubernetes-packages/   # kubelet/kubeadm/kubectl from pkgs.k8s.io, version-held
    kubeadm-init/          # Runs on control_plane only: kubeadm init, Flannel CNI, join-token generation
    kubeadm-join/           # Runs on worker only: kubeadm join, using the token shared via delegate_facts
```

## Workflow

```bash
# 1. Terraform: provision VMs, generate ansible/inventory/dev.ini
cd terraform/environments/dev
cp terraform.tfvars.example terraform.tfvars   # fill in real values; never commit this file
export VSPHERE_USER=... VSPHERE_PASSWORD=... VSPHERE_SERVER=...
terraform init
terraform plan
terraform apply

# 2. Ansible: bootstrap the cluster on those VMs (separate, explicit step --
#    not triggered by Terraform; see ONPREM_ORCHESTRATION_DECISION.md)
cd ../../../ansible
ansible-galaxy collection install -r requirements.yml
ansible-playbook playbooks/site.yml
```

## Why VMs aren't provisioned with `network`/`datastore`/`datacenter` created by Terraform

Unlike `platforms/aws/terraform/modules/vpc`, which creates AWS networking
from scratch, this module expects the vSphere datacenter/cluster/datastore/
network to already exist — normal for an on-prem environment where that
infrastructure is managed by whoever runs vCenter, not spun up per-project.

## Once the cluster exists

The same Spark Operator and K8s manifests already used for
`platforms/aws/k8s/manifests/` become deployable here with a different
`kubeconfig` — that's the "works as if on cloud" part. Not wired up yet;
see `ONPREM_ORCHESTRATION_DECISION.md`'s "does NOT (yet) do" section.
