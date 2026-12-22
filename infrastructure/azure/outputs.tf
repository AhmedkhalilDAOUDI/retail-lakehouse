output "storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "lake_paths" {
  description = "ABFS locations for the three medallion layers."
  value = {
    for layer, container in azurerm_storage_container.layer :
    layer => "abfss://${container.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
  }
}

output "databricks_workspace_url" {
  value = var.enable_databricks ? azurerm_databricks_workspace.compute[0].workspace_url : null
}

output "access_connector_id" {
  value = var.enable_databricks ? azurerm_databricks_access_connector.lake[0].id : null
}
