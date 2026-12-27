terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "=5.0.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "=1.149.0"
    }
  }

  # Separate state file from infrastructure/. The resource cleaner deletes the workspace, and
  # this way the notebooks are planned after the workspace has been recreated.
  backend "azurerm" {
    resource_group_name  = "Terraform"
    storage_account_name = "defaultterraformstorage"
    container_name       = "tfstate"
    key                  = "databricks-workspace.tfstate"
    use_azuread_auth     = true
  }
}
