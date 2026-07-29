variable "datacenter" {
  description = "vSphere datacenter name (existing, not created by this module)"
  type        = string
}

variable "compute_cluster" {
  description = "vSphere compute cluster name (existing) nodes are provisioned into"
  type        = string
}

variable "datastore" {
  description = "vSphere datastore name (existing) for node VM disks"
  type        = string
}

variable "network" {
  description = "vSphere network/port group name (existing) nodes attach to"
  type        = string
}

variable "template_name" {
  description = "Name of the existing VM template (or content library item) to clone nodes from -- must already have cloud-init or open-vm-tools guest customization support"
  type        = string
}

variable "domain" {
  description = "DNS domain suffix applied to each node's guest customization"
  type        = string
}

variable "ipv4_netmask" {
  description = "CIDR prefix length for node static IPs, e.g. 24 for a /24"
  type        = number
}

variable "ipv4_gateway" {
  description = "Default gateway for node static IPs"
  type        = string
}

variable "ssh_public_key" {
  description = "SSH public key injected via cloud-init guestinfo userdata for Ansible's initial access -- never a private key or password"
  type        = string
  sensitive   = false # a public key is not secret; kept explicit rather than defaulted to sensitive=true to avoid masking legitimate plan output
}

variable "nodes" {
  description = "Map of node name -> node spec. `role` is a free-form tag consumed by the Ansible inventory renderer (e.g. control_plane, worker), not interpreted by this module."
  type = map(object({
    role       = string
    num_cpus   = number
    memory_mb  = number
    disk_gb    = number
    ip_address = string
  }))

  validation {
    condition     = alltrue([for n in values(var.nodes) : n.num_cpus > 0 && n.memory_mb > 0 && n.disk_gb > 0])
    error_message = "num_cpus, memory_mb, and disk_gb must all be positive for every node."
  }
}
