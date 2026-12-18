import pandas as pd
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Parse the stations and assign the stations to h3_id
@dp.table(
    name = "stations_by_grid",
    comment = "Stations per H3 grid"
)
def parse_stations():

    # Read the geometry table
    geometry_df = spark.read.table("japan_rail.stations.grids_geometry")

    # Read the stations list + drop year
    stations_df = spark.read.table("japan_rail.stations.stations").drop("year")

    # Lookup station h3 grid using h3_longlatash3string from lat/long
    stations_df = stations_df.withColumn(
        "h3_id",
        F.expr("h3_longlatash3string(longitude, latitude, 5)"),
    )

    # Join stations df with geometry
    stations_by_grid = (geometry_df
                        .join(stations_df, "h3_id")
                        .groupBy("h3_id")
                        .agg(F.array_sort(F.collect_set("name"))
                        .alias("stations")))

    # Return df
    return stations_by_grid