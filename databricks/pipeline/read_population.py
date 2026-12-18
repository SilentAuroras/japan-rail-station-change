import pandas as pd
from pyspark import pipelines as dp
from rasterstats import zonal_stats

# Function handler for each worker
def process_population(batches):

    # Iterate over each mapInPandas batch
    for batch in batches:

        # Group the batch by year, to pull relevant GeoTIFF
        for year in range(2015, 2027):

            # Zonal stats to clip WKT geometry from tabel over population tif
            population = zonal_stats(
                batch['geometry_wkt'],
                f"/Volumes/japan_rail/stations/data/population/jpn_pop_{year}_CN_1km_R2025A_UA_v1.tif",
                stats = ['sum']
            )

            # Create dataframe and return df
            yield pd.DataFrame(
                {
                    "year": year,                                   # Year INT
                    "h3_id": batch['h3_id'],                        # h3_id STRING
                    "population": [p['sum'] for p in population],   # population DOUBLE
                }
            )

# Parse population per grid, read from GeoTIFF files
@dp.table(
    name = "population_by_grid",
    comment = "Population per grid, read from GeoTIFF files"
)
def read_population_by_grid():

    # Read the grids_geometry table for h3 grids and geometry
    grids_df = spark.read.table("japan_rail.stations.grids_geometry")

    # Iterate over grids
    population_df = grids_df.mapInPandas(
        process_population,
        schema = "year INT, h3_id STRING, population DOUBLE",
    )

    # Return dataframe
    return population_df
