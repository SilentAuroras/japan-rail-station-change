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
    coastline_new = coastline.to_crs(epsg=6933)
    coastline_new["geometry"] = coastline_new.buffer(12_000)
    grids_df = coastline_new.to_crs(epsg=4326).h3.polyfill_resample(resolution)

    # Union join coastline with h3 grids
    land = unary_union(coastline.to_crs(epsg=6933).geometry)
    grids_df = grids_df.to_crs(epsg=6933)
    grids_df['geometry'] = grids_df.intersection(land)
    
    # Drop empty results, and recast to EPSG 4326
    grids_df = grids_df[~grids_df.geometry.is_empty].to_crs(epsg=4326)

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