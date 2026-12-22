// Create folder for dashboards in volume - /Volumes/japan_rail/stations/dashboards/
resource "databricks_directory" "dashboards_directory" {
  path = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/dashboards/"
}

// Upload dashboards json volume - "/Volumes/japan_rail/stations/dashboards/*.json"
resource "databricks_file" "dashboards" {
  for_each = fileset("${path.module}/../dashboards", "**")
  source   = "${path.module}/../dashboards/${each.value}"
  path     = "${databricks_directory.dashboards_directory.path}/${each.value}"
  depends_on = [
    databricks_directory.dashboards_directory
  ]
}

// Dashboard for table - stations
resource "databricks_dashboard" "dashboard_table_stations" {
  display_name      = "Table - Stations"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${databricks_file.dashboards.path}/dashboard_table_stations.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboards_directory.path

  // Wait for file uploads
  depends_on = [
    databricks_file.dashboards
  ]
}

// Dashboard for table - grids_geometry
resource "databricks_dashboard" "dashboard_table_grids_geometry" {
  display_name      = "Table - Stations"
  warehouse_id      = data.databricks_sql_warehouse.starter.id
  file_path         = "${databricks_file.dashboards.path}/dashboard_table_grids_geometry.json"
  embed_credentials = false
  parent_path       = databricks_directory.dashboards_directory.path

  // Wait for file uploads
  depends_on = [
    databricks_file.dashboards
  ]
}