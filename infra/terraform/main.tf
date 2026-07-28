resource "azurerm_resource_group" "this" {
  name     = "rg-${var.prefix}-lakehouse"
  location = var.location
  tags     = var.tags
}

# ---------------------------------------------------------------- ADLS Gen2
resource "azurerm_storage_account" "adls" {
  name                     = "st${var.prefix}lake"
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true # Hierarchical namespace -> Data Lake Gen2
  min_tls_version          = "TLS1_2"
  tags                     = var.tags
}

resource "azurerm_storage_container" "medallion" {
  for_each              = toset(["bronze", "silver", "gold", "landing"])
  name                  = each.value
  storage_account_name  = azurerm_storage_account.adls.name
  container_access_type = "private"
}

# ---------------------------------------------------------------- Key Vault
resource "azurerm_key_vault" "kv" {
  name                       = "kv-${var.prefix}-lake"
  resource_group_name        = azurerm_resource_group.this.name
  location                   = azurerm_resource_group.this.location
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  purge_protection_enabled   = false
  soft_delete_retention_days = 7
  enable_rbac_authorization  = true
  tags                       = var.tags
}

# ---------------------------------------------------------------- Databricks
resource "azurerm_databricks_workspace" "dbx" {
  name                = "dbw-${var.prefix}-lake"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  sku                 = "premium"
  tags                = var.tags
}

# ---------------------------------------------------------------- Data Factory
resource "azurerm_data_factory" "adf" {
  name                = "adf-${var.prefix}-lake"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  identity {
    type = "SystemAssigned"
  }
  tags = var.tags
}

# Grant ADF managed identity read/write on the lake
resource "azurerm_role_assignment" "adf_storage" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.adf.identity[0].principal_id
}
