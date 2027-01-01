# Japan Rail Station Change

Geospatial mapping of how Japan’s rail network and surrounding populations has changed over time.

The goal of this learning project is to identify any correlations between population changes, station changes or closures, and present it in simplified data pipeline on Databricks. Analysis on a yearly basis is done from 2015 to 2026, due to data availability.

Three versions of the project exist within the repo, each with their respective readme:
1. [Databricks](databricks/) - Current version
2. [Databricks-dab](databricks-dab/) - Older initial rough draft of pipeline
3. [Local](local/) - Initial discovery Jupyter notebook

## Prerequisites
1. The following tools are necessary for deployment:
   1. Databricks Account + CLI
   2. Terraform

2. Due to Databricks' free tier restrictions, terraform can not create the catalog, so the following SQL command should be executed in the target account.
 ```sql
  -- Create catalog for project
  CREATE CATALOG japan_rail;
```

3. Deploy using terraform
```bash
az login
cd databricks/terraform/
terraform init
terraform apply 
```
## Data Preparation

### Station Data
A list of train stations is created using Geofabrik's OpenStreetMap data exports. Japan is specifically selected from [Geofabrik](https://download.geofabrik.de/asia/japan/#), and the PBF files are downloaded for years 2015 to 2027. Example file is ```japan-140101.osm.pbf```.

Once all exports are downloaded, the following osmium query exported railway stations, and saved the resulting data as GeoJSON files.
```bash
osmium tags-filter <pbf_file> nwr/railway=station -o /tmp/stations.osm.pbf --overwrite
osmium export /tmp/stations.osm.pbf -o "pbf_exports/stations-${year}.geojson" --overwrite
```

These GeoJSON files are added to the [pbf_exports](databricks/data/pbf_exports/) folder which are uploaded to databricks upon terraform execution. These files will be read from the Databricks volume into a ```stations``` table.

### Population Rasters
Population Geotiff are downloaded from the WorldPop datasets [here](https://hub.worldpop.org/geodata/listing?id=136
). No parsing is necessary, so these files can be found in the [population](databricks/data/population/) folder.

## Data flow
![dataflow](databricks/screenshots/dataflow.png)
## Attribution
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