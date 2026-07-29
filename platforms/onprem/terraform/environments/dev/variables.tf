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
}

variable "ipv4_netmask" {
  description = "CIDR prefix length for node static IPs"
  type        = number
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
}
