variable "subscription_id" {
  description = "Azure subscription to deploy into."
  type        = string
}

variable "name" {
  description = "Prefix for resource names: 3 to 12 lowercase letters and digits."
  type        = string
  default     = "rotor"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,11}$", var.name))
    error_message = "name must be 3 to 12 lowercase letters and digits, starting with a letter."
  }
}

variable "location" {
  type    = string
  default = "westeurope"
}

variable "kubernetes_version" {
  description = "AKS version; the region's default when null."
  type        = string
  default     = null
}

variable "node_count" {
  type    = number
  default = 2
}

variable "node_vm_size" {
  type    = string
  default = "Standard_D2s_v5"
}

variable "storage_replication" {
  description = "LRS, ZRS, GRS or GZRS."
  type        = string
  default     = "ZRS"
}

variable "loadtest_storage_replication" {
  description = "Replication of the premium load test account: LRS or ZRS."
  type        = string
  default     = "LRS"
}

variable "container_name" {
  type    = string
  default = "rotor"
}

variable "kubernetes_namespace" {
  description = "Namespace of the Helm release."
  type        = string
  default     = "rotor"
}

variable "service_account_name" {
  description = "ServiceAccount that may use the storage identity."
  type        = string
  default     = "rotor"
}

variable "tags" {
  type    = map(string)
  default = {}
}
