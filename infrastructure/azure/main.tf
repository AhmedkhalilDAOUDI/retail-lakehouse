locals {
  layers = toset(["bronze", "silver", "gold"])
  tags = {
    project     = "retail-lakehouse"
    environment = "development"
    managed_by  = "terraform"
  }
}

resource "azurerm_resource_group" "retail" {
  name     = "rg-${var.name_prefix}"
  location = var.location
  tags     = local.tags
}

# Azure Data Lake Storage Gen2: storage persists independently of compute.
resource "azurerm_storage_account" "lake" {
  name                            = var.storage_account_name
  resource_group_name             = azurerm_resource_group.retail.name
  location                        = azurerm_resource_group.retail.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  https_traffic_only_enabled      = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false
  # Development endpoint still reachable over the public network. Data requires
  # Entra ID authorization. Private endpoints and VNet integration are a later step.
  public_network_access_enabled = true
  tags                          = local.tags
}

resource "azurerm_storage_container" "layer" {
  for_each              = local.layers
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# Premium workspace is optional; the default doesn't provision Databricks,
# nor does either mode provision any compute cluster or schedule.
resource "azurerm_databricks_workspace" "compute" {
  count                       = var.enable_databricks ? 1 : 0
  name                        = "dbw-${var.name_prefix}"
  resource_group_name         = azurerm_resource_group.retail.name
  location                    = azurerm_resource_group.retail.location
  sku                         = "premium"
  managed_resource_group_name = "rg-${var.name_prefix}-dbw-managed"

  custom_parameters {
    no_public_ip = true
  }
  tags = local.tags
}

resource "azurerm_databricks_access_connector" "lake" {
  count               = var.enable_databricks ? 1 : 0
  name                = "dac-${var.name_prefix}"
  resource_group_name = azurerm_resource_group.retail.name
  location            = azurerm_resource_group.retail.location
  identity {
    type = "SystemAssigned"
  }
  tags = local.tags
}

# The transformation identity can read raw Bronze but cannot modify it.
# It can write curated Silver and Gold, scoped to their containers only.
resource "azurerm_role_assignment" "transform" {
  for_each = var.enable_databricks ? {
    bronze = "Storage Blob Data Reader"
    silver = "Storage Blob Data Contributor"
    gold   = "Storage Blob Data Contributor"
  } : {}

  scope                = "${azurerm_storage_account.lake.id}/blobServices/default/containers/${azurerm_storage_container.layer[each.key].name}"
  role_definition_name = each.value
  principal_id         = azurerm_databricks_access_connector.lake[0].identity[0].principal_id
  principal_type       = "ServicePrincipal"
}

# Separate explicitly supplied data-plane identities; no storage account keys.
resource "azurerm_role_assignment" "ingestion" {
  count                = var.ingestion_principal_id == null ? 0 : 1
  scope                = "${azurerm_storage_account.lake.id}/blobServices/default/containers/${azurerm_storage_container.layer["bronze"].name}"
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.ingestion_principal_id
}

resource "azurerm_role_assignment" "report" {
  count                = var.report_principal_id == null ? 0 : 1
  scope                = "${azurerm_storage_account.lake.id}/blobServices/default/containers/${azurerm_storage_container.layer["gold"].name}"
  role_definition_name = "Storage Blob Data Reader"
  principal_id         = var.report_principal_id
}
