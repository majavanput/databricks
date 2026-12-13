# Azure Provider source and version being used
terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "=5.0.0"
    }
  }

  # State lives outside this configuration, in a resource group the resource cleaner skips.
  # It was created by hand, so Terraform never has to create its own backend.
  backend "azurerm" {
    resource_group_name  = "Terraform"
    storage_account_name = "defaultterraformstorage"
    container_name       = "tfstate"
    key                  = "databricks.tfstate"
    use_azuread_auth     = true # Entra ID instead of storage keys: also works with shared keys disabled
  }
}
