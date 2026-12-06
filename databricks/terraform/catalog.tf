// Single schema for project
resource "databricks_schema" "rail_station_changes" {
  name         = "rail_station_changes"
  catalog_name = "japan_rail"
}