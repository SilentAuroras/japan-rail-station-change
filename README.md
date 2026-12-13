# Japan Rail Station Change

Geospatial mapping of how Japan’s rail network and surrounding populations has changed over time
Geospatial mapping of how Japan’s rail network and surrounding populations has changed over time.

The goal of this learning project is to identify any correlations between population changes, station changes or closures, and present it in simplified data pipeline on Databricks.

Three versions of the project exist within the repo, each with their respective readme:
1. [Databricks](databricks/) - Current version
2. [Databricks-dab](databricks-dab/) - Older initial rough draft of pipeline
3. [Local](local/) - Initial discovery Jupyter notebook

### Attribution
- Japan stations list (online): Overpass API
  - Producer: OpenStreetMap contributors (queried via Overpass API instance)
  - License: Open Database License (ODbL) 1.0 (OpenStreetMap data license)
- Japan stations list (offline): [Geofabrik](https://download.geofabrik.de/asia)
  - Producer: Geofabrik GmbH (extracts of OpenStreetMap data)
  - License: Open Database License (ODbL) 1.0 (OpenStreetMap data license)
- Japan coastline shp files: [Humdata](https://data.humdata.org/dataset/cod-xa-jpn)
  - Producer: OCHA Regional Office for Asia and the Pacific (ROAP)
  - License: Creative Commons Attribution for Intergovernmental Organizations (CC BY-IGO 3.0)
- Population data: [WorldPop](https://hub.worldpop.org/geodata/summary?id=77823)
  - Producer: WorldPop
  - License: Creative Commons Attribution 4.0 International (CC BY 4.0)