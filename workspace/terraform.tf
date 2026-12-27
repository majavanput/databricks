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

  # One state file per Databricks workspace: the provider refuses to read notebooks that belong to
  # another workspace, and the resource cleaner makes the pipeline create a new one regularly.
  # The pipeline therefore passes the key: terraform init -backend-config="key=..."
  backend "azurerm" {
    resource_group_name  = "Terraform"
    storage_account_name = "defaultterraformstorage"
    container_name       = "tfstate"
    use_azuread_auth     = true
  }
}
