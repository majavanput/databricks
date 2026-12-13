resource "azurerm_resource_group" "databricks" {
  name     = var.resource_group_name
  location = var.location
}

resource "azurerm_databricks_workspace" "databricks" {
  name                        = var.databricks_workspace_name
  resource_group_name         = azurerm_resource_group.databricks.name
  location                    = azurerm_resource_group.databricks.location
  managed_resource_group_name = var.databricks_managed_resource_group_name

  # The workspace itself is free: you only pay (DBUs + VMs) while compute is running.
  # Standard tier is retired for new workspaces, and Unity Catalog needs Premium anyway.
  sku = "premium"

  custom_parameters {
    # Cost saving: with no_public_ip = true (secure cluster connectivity) Azure puts a
    # NAT Gateway in the managed resource group, which is billed per hour even when
    # no cluster runs (roughly $1 a day). Setting it to false skips the NAT Gateway; cluster nodes
    # then get a public IP, which is only billed while a cluster runs. Fine for personal use,
    # not something to copy to a work environment.
    no_public_ip = false

    # The managed (DBFS root) storage account defaults to geo-redundant storage; local redundancy is cheaper.
    storage_account_sku_name = "Standard_LRS"
  }
}
