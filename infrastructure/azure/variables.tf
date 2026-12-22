variable "subscription_id" {
  description = "Azure subscription ID. Supply only when planning a real deployment."
  type        = string
  validation {
    condition     = can(regex("^[0-9a-fA-F-]{36}$", var.subscription_id))
    error_message = "Provide a UUID-form subscription ID."
  }
}

variable "location" {
  description = "Azure region; verify availability and cost before deployment."
  type        = string
  default     = "westeurope"
}

variable "name_prefix" {
  description = "Short project prefix for Azure resources."
  type        = string
  default     = "retail-lakehouse-dev"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,30}$", var.name_prefix))
    error_message = "Use 3–31 lowercase letters, digits, or hyphens, beginning with a letter."
  }
}

variable "storage_account_name" {
  description = "Globally unique lowercase Azure Storage account name."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9]{3,24}$", var.storage_account_name))
    error_message = "Use 3–24 lowercase letters or digits."
  }
}

variable "enable_databricks" {
  description = "Explicit opt-in to create a Premium Databricks workspace and access connector. No compute cluster is created."
  type        = bool
  default     = false
}

variable "ingestion_principal_id" {
  description = "Optional Entra object ID for Bronze-only ingestion. Null leaves role provisioning to the operator."
  type        = string
  default     = null
  nullable    = true
  validation {
    condition     = var.ingestion_principal_id == null ? true : can(regex("^[0-9a-fA-F-]{36}$", var.ingestion_principal_id))
    error_message = "Provide an Entra principal object ID (UUID)."
  }
}

variable "report_principal_id" {
  description = "Optional Entra object ID for read-only Gold dashboard access."
  type        = string
  default     = null
  nullable    = true
  validation {
    condition     = var.report_principal_id == null ? true : can(regex("^[0-9a-fA-F-]{36}$", var.report_principal_id))
    error_message = "Provide an Entra principal object ID (UUID)."
  }
}
