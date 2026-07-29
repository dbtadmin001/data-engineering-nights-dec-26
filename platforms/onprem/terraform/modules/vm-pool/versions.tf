terraform {
  required_version = "~> 1.9"

  required_providers {
    vsphere = {
      source  = "vmware/vsphere" # hashicorp/vsphere is a deprecated alias -- vmware/vsphere is the current provider source
      version = "~> 2.8"
    }
  }
}
