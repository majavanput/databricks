provider "azurerm" {
  subscription_id = var.subscription_id

  features {}
}

# The workspace is created by the infrastructure configuration; here it is only looked up.
data "azurerm_databricks_workspace" "databricks" {
  name                = var.databricks_workspace_name
  resource_group_name = var.resource_group_name
}

# Signs in as the same service principal as azurerm, through the ARM_* environment variables.
# Contributor on the workspace resource makes it a workspace admin the first time it signs in.
provider "databricks" {
  host                        = "https://${data.azurerm_databricks_workspace.databricks.workspace_url}"
  azure_workspace_resource_id = data.azurerm_databricks_workspace.databricks.id
  auth_type                   = "azure-client-secret"
}
