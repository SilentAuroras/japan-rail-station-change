// Repo for pipeline scripts
resource "databricks_repo" "rail_repo" {
  url = "https://github.com/SilentAuroras/japan-rail-station-change.git"
}

// Pipeline declaration
resource "databricks_pipeline" "station_changes" {

  // Name and catalogs
  name    = "Japan Rail Station Changes"
  catalog = "japan_rail"
  schema  = databricks_schema.stations.name

  // Pipeline settings
  development = false
  continuous  = false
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

  // MLFlow experiments
  library {
    glob {
      include = "${databricks_repo.rail_repo.path}/databricks/mlflow/**"
    }
  }
}