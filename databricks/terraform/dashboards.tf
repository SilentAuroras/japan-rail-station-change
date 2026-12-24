// Shared folder for dashboards in the workspace.
resource "databricks_directory" "dashboard_workspace_directory" {
  path = "/Shared/Japan Rail Dashboards"
}

// Dashboard for table - stations
resource "databricks_dashboard" "dashboard_table_stations" {
  display_name      = "Table - stations"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${path.module}/../dashboards/dashboard_table_stations.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboard_workspace_directory.path

  // Define schema for pipeline context
  dataset_schema = databricks_schema.stations.name
}

// Dashboard for table - grids_geometry
resource "databricks_dashboard" "dashboard_table_grids_geometry" {
  display_name      = "Table - grids_geometry"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${path.module}/../dashboards/dashboard_table_grids_geometry.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboard_workspace_directory.path

  // Define schema for pipeline context
  dataset_schema = databricks_schema.stations.name
}

// Dashboard for table - stations_by_grid
resource "databricks_dashboard" "dashboard_table_stations_by_grid" {
  display_name      = "Table - stations_by_grid"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${path.module}/../dashboards/dashboard_table_stations_by_grid.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboard_workspace_directory.path

  // Define schema for pipeline context
  dataset_schema = databricks_schema.stations.name
}

// Dashboard for table - population_by_grid
resource "databricks_dashboard" "dashboard_table_population_by_grid" {
  display_name      = "Table - population_by_grid"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${path.module}/../dashboards/dashboard_table_population_by_grid.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboard_workspace_directory.path

  // Define schema for pipeline context
  dataset_schema = databricks_schema.stations.name
}

// Dashboard for table - grids
resource "databricks_dashboard" "dashboard_table_grids" {
  display_name      = "Table - grids"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${path.module}/../dashboards/dashboard_table_grids.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboard_workspace_directory.path

  // Define schema for pipeline context
  dataset_schema = databricks_schema.stations.name
}