output "resource_group" {
  value = azurerm_resource_group.this.name
}

output "storage_account" {
  value = azurerm_storage_account.adls.name
}

output "databricks_workspace_url" {
  value = "https://${azurerm_databricks_workspace.dbx.workspace_url}"
}

output "data_factory_name" {
  value = azurerm_data_factory.adf.name
}

output "key_vault_uri" {
  value = azurerm_key_vault.kv.vault_uri
}
