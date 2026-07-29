output "nodes" {
  description = "Provisioned node name -> { role, ip_address, moid }"
  value       = module.k8s_nodes.nodes
}

output "ansible_inventory_path" {
  description = "Path to the generated Ansible inventory file"
  value       = local_file.ansible_inventory.filename
}
