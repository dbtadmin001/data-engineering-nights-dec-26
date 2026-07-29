output "nodes" {
  description = "Per-node result: name -> { role, ip_address, moid } -- consumed by the Ansible inventory renderer in the calling environment, not read directly by Ansible"
  value = {
    for name, vm in vsphere_virtual_machine.node : name => {
      role       = var.nodes[name].role
      ip_address = var.nodes[name].ip_address
      moid       = vm.moid
    }
  }
}
