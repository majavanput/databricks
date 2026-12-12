variable "location" {
  description = "Azure region for the resources."
  type        = string
}

variable "subscription_id" {
  description = "ID of the Azure subscription."
  type        = string
}

variable "resource_group_name" {
  description = "Name of the Azure resource group."
  type        = string
}

variable "storage_account_name_terraform" {
  description = "Name of the Azure Storage Account for Terraform."
  type        = string
}
