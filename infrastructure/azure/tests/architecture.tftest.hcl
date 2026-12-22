# A mock provider creates no Azure resources and requires no credentials.
mock_provider "azurerm" {}

variables {
  subscription_id      = "00000000-0000-0000-0000-000000000000"
  storage_account_name = "retaillakehousetest123"
}

run "storage_only" {
  command = plan

  assert {
    condition     = azurerm_storage_account.lake.is_hns_enabled
    error_message = "ADLS must have hierarchical namespace enabled."
  }
  assert {
    condition = (
      azurerm_storage_account.lake.https_traffic_only_enabled &&
      azurerm_storage_account.lake.min_tls_version == "TLS1_2" &&
      !azurerm_storage_account.lake.shared_access_key_enabled &&
      !azurerm_storage_account.lake.allow_nested_items_to_be_public
    )
    error_message = "Data lake must reject plaintext, shared keys and public blob access."
  }
  assert {
    condition = (
      toset(keys(azurerm_storage_container.layer)) == toset(["bronze", "silver", "gold"]) &&
      alltrue([for layer in azurerm_storage_container.layer : layer.container_access_type == "private"])
    )
    error_message = "All three medallion containers must be private."
  }
  assert {
    condition = (
      length(azurerm_databricks_workspace.compute) == 0 &&
      length(azurerm_databricks_access_connector.lake) == 0 &&
      length(azurerm_role_assignment.transform) == 0
    )
    error_message = "The default plan must not create Databricks resources."
  }
  assert {
    condition     = output.lake_paths["gold"] == "abfss://gold@retaillakehousetest123.dfs.core.windows.net/"
    error_message = "Incorrect ABFS path for Gold."
  }
}

run "optional_compute" {
  command = plan

  variables {
    enable_databricks = true
  }

  assert {
    condition = (
      length(azurerm_databricks_workspace.compute) == 1 &&
      azurerm_databricks_workspace.compute[0].sku == "premium" &&
      azurerm_databricks_workspace.compute[0].custom_parameters[0].no_public_ip &&
      azurerm_databricks_access_connector.lake[0].identity[0].type == "SystemAssigned"
    )
    error_message = "The optional workspace must use secure compute networking and managed identity."
  }
  assert {
    condition = (
      azurerm_role_assignment.transform["bronze"].role_definition_name == "Storage Blob Data Reader" &&
      azurerm_role_assignment.transform["silver"].role_definition_name == "Storage Blob Data Contributor" &&
      azurerm_role_assignment.transform["gold"].role_definition_name == "Storage Blob Data Contributor"
    )
    error_message = "Transformations must have read-only Bronze and write permissions only for Silver and Gold."
  }
}

run "data_plane_roles" {
  command = plan
  variables {
    ingestion_principal_id = "11111111-1111-1111-1111-111111111111"
    report_principal_id    = "22222222-2222-2222-2222-222222222222"
  }
  assert {
    condition = (
      azurerm_role_assignment.ingestion[0].role_definition_name == "Storage Blob Data Contributor" &&
      azurerm_role_assignment.report[0].role_definition_name == "Storage Blob Data Reader" &&
      azurerm_role_assignment.ingestion[0].principal_id != azurerm_role_assignment.report[0].principal_id
    )
    error_message = "Separate data-plane writer and reader role assignments required."
  }
}
