variable "vsphere_user" {
  description = "vSphere API user; supply through TF_VAR_vsphere_user from the secret manager"
  type        = string
  sensitive   = true
  default     = ""
}

variable "vsphere_password" {
  description = "vSphere API password; supply through TF_VAR_vsphere_password from the secret manager"
  type        = string
  sensitive   = true
  default     = ""
}

variable "vsphere_server" {
  description = "vCenter hostname; supply through TF_VAR_vsphere_server"
  type        = string
  default     = "vcenter.invalid"
}

variable "allow_unverified_ssl" {
  description = "Skip vCenter TLS certificate verification -- true only for a dev environment with a self-signed cert; must be false once a real CA-signed cert is in place"
  type        = bool
  default     = true
}

variable "datacenter" {
  description = "vSphere datacenter name (existing)"
  type        = string
}

variable "compute_cluster" {
  description = "vSphere compute cluster name (existing)"
  type        = string
}

variable "datastore" {
  description = "vSphere datastore name (existing)"
  type        = string
}

variable "network" {
  description = "vSphere network/port group name (existing)"
  type        = string
}

variable "template_name" {
  description = "Existing cloud-init-enabled VM template to clone nodes from"
  type        = string
}

variable "domain" {
  description = "DNS domain suffix for node guest customization"
  type        = string
  validation {
    condition     = length(trimspace(var.domain)) > 0
    error_message = "domain cannot be empty."
  }
}

variable "ipv4_netmask" {
  description = "CIDR prefix length for node static IPs"
  type        = number
  validation {
    condition     = var.ipv4_netmask >= 16 && var.ipv4_netmask <= 30
    error_message = "ipv4_netmask must be between 16 and 30."
  }
}

variable "ipv4_gateway" {
  description = "Default gateway for node static IPs"
  type        = string
}

variable "ssh_public_key" {
  description = "SSH public key for Ansible's initial access"
  type        = string
}

variable "nodes" {
  description = "Node pool definition -- see terraform.tfvars.example for a 1 control-plane + 2 worker dev-sized default"
  type = map(object({
    role       = string
    num_cpus   = number
    memory_mb  = number
    disk_gb    = number
    ip_address = string
  }))
  validation {
    condition = length(var.nodes) > 0 && alltrue([
      for name, node in var.nodes :
      can(regex("^[a-z0-9][a-z0-9-]{1,62}$", name)) &&
      contains(["control_plane", "worker"], node.role) &&
      node.num_cpus >= 2 && node.memory_mb >= 4096 && node.disk_gb >= 40
    ])
    error_message = "Nodes require DNS-safe names, a supported role, >=2 CPU, >=4096 MB RAM and >=40 GB disk."
  }
}
