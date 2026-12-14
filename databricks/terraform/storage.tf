// Volume for static exports and shape files
resource "databricks_volume" "data" {
  name         = "data"
  comment      = "Volume for static exports and shape files"
  catalog_name = databricks_schema.stations.catalog_name
  schema_name  = databricks_schema.stations.name
  volume_type  = "MANAGED"
}

// Folder for pbf exports
resource "databricks_directory" "pbf_exports" {
  path = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/${databricks_volume.data.name}/pbf_exports/"
}

// Upload pbf exports to volume - "/Volumes/japan_rail/stations/data/pbf_exports/stations-*.geojson"
resource "databricks_file" "pbf_exports" {
  for_each   = fileset("${path.module}/../data/pbf_exports", "**")
  source     = "${path.module}/../data/pbf_exports/${each.value}"
  path       = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/${databricks_volume.data.name}/pbf_exports/${each.value}"
  depends_on = [databricks_directory.pbf_exports]
}

// Folder for reference shape files
resource "databricks_directory" "shape" {
  path = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/${databricks_volume.data.name}/shape/"
}

// Upload Japan reference shape files - "/Volumes/japan_rail/stations/data/shape/"
resource "databricks_file" "shape" {
  for_each   = fileset("${path.module}/../data/shape", "**")
  source     = "${path.module}/../data/shape/${each.value}"
  path       = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/${databricks_volume.data.name}/shape/${each.value}"
  depends_on = [databricks_directory.shape]
}

// Folder for population data
resource "databricks_directory" "population" {
  path = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/${databricks_volume.data.name}/population/"
}

// Upload Japan population files - "/Volumes/japan_rail/stations/data/population/"
resource "databricks_file" "population" {
  for_each   = fileset("${path.module}/../data/population", "**")
  source     = "${path.module}/../data/population/${each.value}"
  path       = "/Volumes/${databricks_volume.data.catalog_name}/${databricks_volume.data.schema_name}/${databricks_volume.data.name}/population/${each.value}"
  depends_on = [databricks_directory.population]
}