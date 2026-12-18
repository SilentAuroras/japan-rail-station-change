-- Define schema
CREATE OR REPLACE TABLE japan_rail.stations.grids (
    CONSTRAINT grid_pk PRIMARY KEY (year, h3_id),
    year         INT    NOT NULL,
    h3_id        STRING NOT NULL,
    geometry_wkt STRING NOT NULL,
    population   DOUBLE,
    stations     ARRAY<STRING>
);

-- Create delta table for ML features
INSERT INTO japan_rail.stations.grids
SELECT
    population_by_grid.year,
    population_by_grid.h3_id,
    grids_geometry.geometry_wkt,
    population_by_grid.population,
    stations_by_grid.stations
FROM japan_rail.stations.population_by_grid
JOIN japan_rail.stations.grids_geometry
    on population_by_grid.h3_id = grids_geometry.h3_id
JOIN japan_rail.stations.stations_by_grid
    on population_by_grid.h3_id = stations_by_grid.h3_id