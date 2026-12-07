# Development environment: on-prem Kubernetes cluster nodes on vSphere.
#
# STATE BACKEND: local, deliberately -- see ../../../ONPREM_ORCHESTRATION_DECISION.md's
# "State backend" section. Do not use this for anything more than a single
# person's throwaway testing. Move to a real remote backend before any real
# use.

terraform {
  required_version = "~> 1.9"

  required_providers {
    vsphere = {
      source  = "vmware/vsphere" # hashicorp/vsphere is a deprecated alias -- vmware/vsphere is the current provider source
      version = "~> 2.8"
    }
    local = {
      source  = "hashicorp/local"
      version = "~> 2.5"
    }
  }
}

# Credentials come from VSPHERE_USER / VSPHERE_PASSWORD / VSPHERE_SERVER
# environment variables (the provider's documented default lookup) -- never
# hardcoded here or in terraform.tfvars.
provider "vsphere" {
  user                 = var.vsphere_user
  password             = var.vsphere_password
  vsphere_server       = var.vsphere_server
  allow_unverified_ssl = var.allow_unverified_ssl
}

module "k8s_nodes" {
  source = "../../modules/vm-pool"

  datacenter      = var.datacenter
  compute_cluster = var.compute_cluster
  datastore       = var.datastore
  network         = var.network
  template_name   = var.template_name
  domain          = var.domain
  ipv4_netmask    = var.ipv4_netmask
  ipv4_gateway    = var.ipv4_gateway
  ssh_public_key  = var.ssh_public_key

  nodes = var.nodes
}

# Terraform's responsibility ends here: VMs exist with known IPs and roles.
# Ansible is run separately (not via a Terraform provisioner -- see
# ONPREM_ORCHESTRATION_DECISION.md) against this generated inventory.
resource "local_file" "ansible_inventory" {
  filename = "${path.module}/../../../ansible/inventory/dev.ini"
  content = templatefile("${path.module}/inventory.tpl", {
    nodes = module.k8s_nodes.nodes
  })
  file_permission = "0640"
}
