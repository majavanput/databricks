output "databricks_workspace_url" {
  description = "URL of the Azure Databricks workspace."
  value       = "https://${azurerm_databricks_workspace.databricks.workspace_url}"
}

output "databricks_workspace_number" {
  description = "Databricks' own ID of the workspace. It changes when the workspace is recreated."
  value       = azurerm_databricks_workspace.databricks.workspace_id
}

output "databricks_workspace_id" {
  description = "Azure resource ID of the Databricks workspace."
  value       = azurerm_databricks_workspace.databricks.id
}
