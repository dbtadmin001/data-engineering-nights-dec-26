# Provisions a pool of VMs on vSphere, cloned from an existing template.
# Does not create the datacenter/cluster/datastore/network -- those are
# expected to already exist in the on-prem environment (unlike AWS, where
# platforms/aws/terraform/modules/vpc creates the network from scratch).

data "vsphere_datacenter" "this" {
  name = var.datacenter
}

data "vsphere_compute_cluster" "this" {
  name          = var.compute_cluster
  datacenter_id = data.vsphere_datacenter.this.id
}

data "vsphere_datastore" "this" {
  name          = var.datastore
  datacenter_id = data.vsphere_datacenter.this.id
}

data "vsphere_network" "this" {
  name          = var.network
  datacenter_id = data.vsphere_datacenter.this.id
}

data "vsphere_virtual_machine" "template" {
  name          = var.template_name
  datacenter_id = data.vsphere_datacenter.this.id
}

resource "vsphere_virtual_machine" "node" {
  for_each = var.nodes

  name             = each.key
  resource_pool_id = data.vsphere_compute_cluster.this.resource_pool_id
  datastore_id     = data.vsphere_datastore.this.id
  folder           = "onprem-k8s"

  num_cpus  = each.value.num_cpus
  memory    = each.value.memory_mb
  guest_id  = data.vsphere_virtual_machine.template.guest_id
  scsi_type = data.vsphere_virtual_machine.template.scsi_type

  network_interface {
    network_id   = data.vsphere_network.this.id
    adapter_type = data.vsphere_virtual_machine.template.network_interface_types[0]
  }

  disk {
    label            = "disk0"
    size             = each.value.disk_gb
    thin_provisioned = data.vsphere_virtual_machine.template.disks[0].thin_provisioned
  }

  clone {
    template_uuid = data.vsphere_virtual_machine.template.id

    customize {
      linux_options {
        host_name = each.key
        domain    = var.domain
      }

      network_interface {
        ipv4_address = each.value.ip_address
        ipv4_netmask = var.ipv4_netmask
      }

      ipv4_gateway = var.ipv4_gateway
    }
  }

  # Injects the Ansible-access SSH key via cloud-init guestinfo -- requires
  # a cloud-init-enabled template. Ansible does the rest; this module's
  # scope ends at "VM exists, is reachable over SSH with this key".
  extra_config = {
    "guestinfo.userdata.encoding" = "base64"
    "guestinfo.userdata" = base64encode(yamlencode({
      users = [{
        name                = "ansible"
        sudo                = "ALL=(ALL) NOPASSWD:ALL"
        ssh_authorized_keys = [var.ssh_public_key]
      }]
    }))
  }

  # Note: vSphere `tags` (via vsphere_tag/vsphere_tag_category) are a
  # separate, heavier mechanism (tag categories, object-type association)
  # not worth the complexity here -- `role` is already tracked in
  # var.nodes and surfaced via this module's outputs for the Ansible
  # inventory renderer to consume directly.

  lifecycle {
    ignore_changes = [
      # Guest customization re-applies on every apply otherwise, forcing an
      # unwanted reboot for a no-op plan.
      clone[0].customize,
    ]
  }
}
