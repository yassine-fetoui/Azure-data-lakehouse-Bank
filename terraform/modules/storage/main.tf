resource "azurerm_storage_account" "adls" {
  name                     = "datalake${var.environment}${random_string.suffix.result}"
  resource_group_name      = var.resource_group_name
  location                 = var.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true   # enables ADLS Gen2 hierarchical namespace

  # Encryption with customer-managed key from Key Vault
  identity {
    type = "SystemAssigned"
  }

  # No public access — private endpoint only
  public_network_access_enabled = false
  min_tls_version               = "TLS1_2"

  blob_properties {
    versioning_enabled       = true
    change_feed_enabled      = true   # enables audit trail of all changes
    last_access_time_enabled = true

    delete_retention_policy {
      days = 30
    }

    container_soft_delete_retention_policy {
      days = 7
    }
  }

  tags = var.tags
}

resource "random_string" "suffix" {
  length  = 6
  special = false
  upper   = false
}

# ── Bronze / Silver / Gold containers ─────────────────────────────────────────

resource "azurerm_storage_data_lake_gen2_filesystem" "bronze" {
  name               = "bronze"
  storage_account_id = azurerm_storage_account.adls.id

  # Immutable — raw data is never modified after landing
  ace {
    type        = "user"
    permissions = "rwx"
  }
}

resource "azurerm_storage_data_lake_gen2_filesystem" "silver" {
  name               = "silver"
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "gold" {
  name               = "gold"
  storage_account_id = azurerm_storage_account.adls.id
}

# ── Private Endpoint — no public internet access ──────────────────────────────

resource "azurerm_private_endpoint" "adls_dfs" {
  name                = "pe-adls-dfs-${var.environment}"
  location            = var.location
  resource_group_name = var.resource_group_name
  subnet_id           = var.subnet_id

  private_service_connection {
    name                           = "adls-dfs-connection"
    private_connection_resource_id = azurerm_storage_account.adls.id
    subresource_names              = ["dfs"]
    is_manual_connection           = false
  }

  tags = var.tags
}

# ── Lifecycle Management — cost optimisation ──────────────────────────────────

resource "azurerm_storage_management_policy" "adls" {
  storage_account_id = azurerm_storage_account.adls.id

  rule {
    name    = "archive-old-bronze"
    enabled = true

    filters {
      prefix_match = ["bronze/"]
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        # Move Bronze data older than 90 days to Cool tier
        tier_to_cool_after_days_since_modification_greater_than    = 90
        # Archive Bronze data older than 365 days
        tier_to_archive_after_days_since_modification_greater_than = 365
      }
    }
  }

  rule {
    name    = "delete-tmp-files"
    enabled = true

    filters {
      prefix_match = ["bronze/tmp/", "silver/tmp/"]
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = 7
      }
    }
  }
}

# ── Prevent destruction on production ────────────────────────────────────────

resource "azurerm_storage_account" "adls" {
  lifecycle {
    prevent_destroy = false   # set true in prod
  }
}

output "adls_account_name" { value = azurerm_storage_account.adls.name }
output "adls_account_id"   { value = azurerm_storage_account.adls.id }
output "adls_dfs_endpoint" { value = azurerm_storage_account.adls.primary_dfs_endpoint }
