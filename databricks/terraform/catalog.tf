// Single schema for project
resource "databricks_schema" "stations" {
  name         = "stations"
  catalog_name = "japan_rail"
}