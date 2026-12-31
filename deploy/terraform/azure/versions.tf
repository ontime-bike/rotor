terraform {
  required_version = ">= 1.9"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "azurerm" {
  subscription_id = var.subscription_id

  # The storage account refuses shared keys, so the provider signs in to it with Entra ID too.
  storage_use_azuread = true

  features {
    storage {
      # Creating the account would otherwise need a data-plane role for whoever runs Terraform.
      data_plane_available = false
    }
  }
}
