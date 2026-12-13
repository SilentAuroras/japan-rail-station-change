from pyspark import pipelines as dp
from pyspark.sql import functions as F
from sedona.spark import SedonaContext

# Table - List of all stations by year
@dp.table(
    name="stations",
    comment="List of all stations by year"
)
def read_stations():
    """
    Load and parse station list geojson files by year
    :return: stations_df: dataframe of all stations within a given year (year, name, latitude, longitude)
    """

    # Initialize Sedona context
    sedona = SedonaContext.create(spark)

    # Load all the geojson files
    df = (
        spark.read.format("json")
        .option("multiLine", "true")
        .load("/Volumes/japan_rail/stations/data/pbf_exports/stations-*.geojson")
        .withColumn("source_file", F.col("_metadata.file_path"))
        .select(F.explode("features").alias("feature"), "source_file")
        .select("feature.*", "source_file")
    )

    # Extract year, name, latitude, and longitude from the geojson features
    return df.select(
        # Year
        F.regexp_extract("source_file", r"stations-(\d{4})\.geojson$", 1).cast("int").alias("year"),
        # Name
        F.expr("properties")["name:ja"].alias("name"),
        # Latitude
        F.expr("ST_Y(ST_Centroid(ST_GeomFromGeoJSON(concat('{\"type\":\"', geometry.type, '\",\"coordinates\":[', array_join(geometry.coordinates, ','), ']}'))))").alias("latitude"),
        # Longitude
        F.expr("ST_X(ST_Centroid(ST_GeomFromGeoJSON(concat('{\"type\":\"', geometry.type, '\",\"coordinates\":[', array_join(geometry.coordinates, ','), ']}'))))").alias("longitude"),
    )