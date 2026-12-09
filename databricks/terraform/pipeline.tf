// Repo for pipeline scripts
resource "databricks_repo" "rail_repo" {
  url = "https://github.com/SilentAuroras/japan-rail-station-change.git"
}

// Pipeline declaration
resource "databricks_pipeline" "rail_pipeline" {

  // Name and catalogs
  name    = "rail_pipeline"
  catalog = "japan_rail"
  schema  = databricks_schema.rail_station_changes.catalog_name

  // Pipeline settings
  development = false
  continuous  = false
  photon      = true
  serverless  = true

  // Install dependencies
  environment {
    dependencies = [
      "-r /Workspace${databricks_repo.rail_repo.path}/databricks/requirements.txt",
    ]
  }

  // Pipeline scripts
  library {
    glob {
      include = "${databricks_repo.rail_repo.path}/databricks/pipeline/**"
    }
  }
}