terraform {
  required_version = ">= 1.5"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.36"
    }
  }

  # Azure Blob backend with lease-based locking
  # Challenge solved: state corruption from concurrent applies
  backend "azurerm" {
    resource_group_name  = "rg-terraform-state"
    storage_account_name = "tfstatedataplatform"
    container_name       = "tfstate"
    key                  = "azure-data-lakehouse.tfstate"
    use_azuread_auth     = true   # no storage account keys in config
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = false
      recover_soft_deleted_key_vaults = true
    }
    resource_group {
      prevent_deletion_if_contains_resources = true
    }
  }
}

data "azurerm_client_config" "current" {}

locals {
  tags = {
    Project     = "azure-data-lakehouse"
    Environment = var.environment
    ManagedBy   = "terraform"
    Owner       = "yassine-fetoui"
  }
}

resource "azurerm_resource_group" "main" {
  name     = "rg-data-platform-${var.environment}"
  location = var.location
  tags     = local.tags
}

module "networking" {
  source              = "./modules/networking"
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location
  environment         = var.environment
  vnet_address_space  = var.vnet_address_space
  tags                = local.tags
}

module "security" {
  source              = "./modules/security"
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location
  environment         = var.environment
  tenant_id           = data.azurerm_client_config.current.tenant_id
  object_id           = data.azurerm_client_config.current.object_id
  tags                = local.tags
}

module "storage" {
  source              = "./modules/storage"
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location
  environment         = var.environment
  key_vault_id        = module.security.key_vault_id
  subnet_id           = module.networking.private_subnet_id
  tags                = local.tags
}

module "eventhubs" {
  source              = "./modules/eventhubs"
  resource_group_name = azurerm_resource_group.main.name
  location            = var.location
  environment         = var.environment
  subnet_id           = module.networking.private_subnet_id
  tags                = local.tags
}

module "databricks" {
  source                  = "./modules/databricks"
  resource_group_name     = azurerm_resource_group.main.name
  location                = var.location
  environment             = var.environment
  vnet_id                 = module.networking.vnet_id
  public_subnet_name      = module.networking.databricks_public_subnet_name
  private_subnet_name     = module.networking.databricks_private_subnet_name
  adls_account_name       = module.storage.adls_account_name
  key_vault_id            = module.security.key_vault_id
  tags                    = local.tags
}

module "adf" {
  source                   = "./modules/adf"
  resource_group_name      = azurerm_resource_group.main.name
  location                 = var.location
  environment              = var.environment
  adls_account_name        = module.storage.adls_account_name
  eventhubs_namespace_name = module.eventhubs.namespace_name
  key_vault_id             = module.security.key_vault_id
  databricks_workspace_url = module.databricks.workspace_url
  tags                     = local.tags
}
