import geopandas as gpd
import h3pandas
from pyspark import pipelines as dp
from shapely.ops import unary_union

# Table - Grids and geometry defined from Japan's coastline
@dp.table(
    name = "grids_geometry",
    comment = "Grids and geometry defined from Japan's coastline"
)
def create_grids():
    """
    Create grids and geometries from Japan's coastline using H3
    :return: grids_df: dataframe of all grids and geometries
    """

    # Load geometry file for bounding coastlines
    # EPSG:4326 - https://data.humdata.org/dataset/cod-xa-jpn
    coastline = gpd.read_file("/Volumes/japan_rail/stations/data/shape/jpn_admbnda_adm0_2019.shp")

    # Set the grid size, 5 sets roughly 1700 grids
    resolution = 5

    # Generate H3 grids
    grids_df = coastline.h3.polyfill_resample(resolution)

    # Add wkt geometry to df
    grids_df["geometry_wkt"] = grids_df.geometry.to_wkt()

    # Reset index
    grids_df = grids_df.reset_index()

    # Keep h3_polyfill and wkt geometry columns
    grids_df = grids_df[["h3_polyfill", "geometry_wkt"]]

    # Rename column
    grids_df = grids_df.rename(columns={"h3_polyfill": "h3_id"})

    # Return spark df
    return spark.createDataFrame(grids_df)