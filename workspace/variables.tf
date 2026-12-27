variable "subscription_id" {
  description = "ID of the Azure subscription."
  type        = string
}

variable "resource_group_name" {
  description = "Name of the Azure resource group that contains the Databricks workspace."
  type        = string
}

variable "databricks_workspace_name" {
  description = "Name of the Azure Databricks workspace to deploy into."
  type        = string
}

variable "notebook_folder" {
  description = "Folder in the Databricks workspace where the notebooks are placed."
  type        = string
}
