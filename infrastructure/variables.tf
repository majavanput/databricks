variable "location" {
  description = "Azure region for the resources."
  type        = string
}

variable "subscription_id" {
  description = "ID of the Azure subscription."
  type        = string
}

variable "resource_group_name" {
  description = "Name of the Azure resource group for Databricks."
  type        = string
}

variable "databricks_workspace_name" {
  description = "Name of the Azure Databricks workspace."
  type        = string
}

variable "databricks_managed_resource_group_name" {
  description = "Name of the resource group that Azure Databricks creates and manages for the workspace."
  type        = string
}
