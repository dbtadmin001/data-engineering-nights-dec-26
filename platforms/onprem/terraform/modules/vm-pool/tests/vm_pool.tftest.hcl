# Native Terraform tests (1.7+ mock providers) -- no real vSphere
# credentials needed. Proves the module's resource-wiring logic (node spec
# -> vsphere_virtual_machine attributes, output shape) without touching
# real infrastructure. Does NOT prove the module works against a real
# vCenter -- see ONPREM_ORCHESTRATION_DECISION.md's verification-reality
# section.

mock_provider "vsphere" {
  mock_data "vsphere_datacenter" {
    defaults = {
      id = "datacenter-1"
    }
  }

  mock_data "vsphere_compute_cluster" {
    defaults = {
      id                = "domain-c1"
      resource_pool_id  = "resgroup-1"
    }
  }

  mock_data "vsphere_datastore" {
    defaults = {
      id = "datastore-1"
    }
  }

  mock_data "vsphere_network" {
    defaults = {
      id = "network-1"
    }
  }

  mock_data "vsphere_virtual_machine" {
    defaults = {
      id                      = "vm-template-1"
      guest_id                = "ubuntu64Guest"
      scsi_type               = "pvscsi"
      network_interface_types = ["vmxnet3"]
      disks                   = [{ thin_provisioned = true }]
    }
  }
}

variables {
  datacenter      = "test-dc"
  compute_cluster = "test-cluster"
  datastore       = "test-datastore"
  network         = "test-network"
  template_name   = "test-template"
  domain          = "test.local"
  ipv4_netmask    = 24
  ipv4_gateway    = "10.0.0.1"
  ssh_public_key  = "ssh-ed25519 AAAATEST test@example.com"
  nodes = {
    "test-cp-1" = {
      role       = "control_plane"
      num_cpus   = 2
      memory_mb  = 4096
      disk_gb    = 40
      ip_address = "10.0.0.10"
    }
    "test-worker-1" = {
      role       = "worker"
      num_cpus   = 4
      memory_mb  = 8192
      disk_gb    = 80
      ip_address = "10.0.0.11"
    }
  }
}

run "plan_creates_one_vm_per_node" {
  command = plan

  assert {
    condition     = length(vsphere_virtual_machine.node) == 2
    error_message = "Expected exactly 2 VMs planned, one per entry in var.nodes"
  }
}

run "vm_specs_pass_through_from_node_map" {
  command = plan

  assert {
    condition     = vsphere_virtual_machine.node["test-cp-1"].num_cpus == 2
    error_message = "control-plane num_cpus should pass through from var.nodes"
  }

  assert {
    condition     = vsphere_virtual_machine.node["test-worker-1"].memory == 8192
    error_message = "worker memory_mb should pass through from var.nodes as memory"
  }

  assert {
    condition     = vsphere_virtual_machine.node["test-cp-1"].disk[0].size == 40
    error_message = "control-plane disk_gb should pass through as disk size"
  }
}

run "apply_outputs_surface_role_and_ip_for_inventory_renderer" {
  command = apply

  assert {
    condition     = output.nodes["test-cp-1"].role == "control_plane"
    error_message = "Output must surface each node's role -- the Ansible inventory template groups on this"
  }

  assert {
    condition     = output.nodes["test-worker-1"].ip_address == "10.0.0.11"
    error_message = "Output must surface each node's static IP for the Ansible inventory"
  }
}

run "rejects_non_positive_resource_specs" {
  command = plan

  variables {
    nodes = {
      "test-bad-node" = {
        role       = "worker"
        num_cpus   = 0
        memory_mb  = 8192
        disk_gb    = 80
        ip_address = "10.0.0.99"
      }
    }
  }

  expect_failures = [
    var.nodes,
  ]
}
