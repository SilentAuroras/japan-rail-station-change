// Import providers
terraform {
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "1.146.0"
    }
  }
}

// Databricks provider - auth from CLI
provider "databricks" {
  profile = "DEFAULT"
}