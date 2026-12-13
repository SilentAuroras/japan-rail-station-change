# Databricks (old)

### Description
The purpose of this project is to help identify areas in Japan that are underserved or overloaded based on the relationship between train station coverage and population density. The goal is to identify areas that do not have an appropriate number of stations, stations in wrong relative location for population centers, changes in stations, or general outliers.

### Requirements
1. Databricks account and CLI

### Project Breakdown
1. Databricks
   1. This version uses a similar setup from the Jupyter notebook, but creates a deployment in the Databricks free tier.
   2. Databricks serverless free-tier has issues with the following packages, so parsing is done locally:
      1. osmium
      2. rasterstats
      3. rasterio
   3. Since rasterio and rasterstats is not allowed on Databricks serverless due to GDAL requirements, the following parquet files are created with the following lines at the end of the local notebook:
      ```python
        # Add year to the final dataframes
        final_df_2016['year'] = 2016
        final_df_2025['year'] = 2025
        
        # Combine dataframes
        df_combined = pd.concat([final_df_2016, final_df_2025], ignore_index=True)
        
        # Just take the 3 columns to assign population by grid
        df_population = df_combined[['h3_id', 'population', 'year']].copy()
        
        # Write the data to parquet file
        df_population.to_parquet('../databricks/data/population-by-grid.parquet')
        ```
   4. The following files will need to be uploaded to the created volume, due to serverless restrictions:
      1. [stations-list-2016](data/stations-list-2016.parquet)
      2. [stations-list-2025](data/stations-list-2025.parquet)
      3. [population-by-grid](data/population-by-grid.parquet)
   

### Deployment

1. Databricks DAB is used to deploy the pipeline, a YAML file is created to deploy this pipeline [dab](databricks/databricks.yml)
2. Run the SQL commands to create catalog, schema, volumes [create-env.sql](databricks/create-env.sql)
3. Deployment steps as follows:
   ```bash
   databricks bundle validate
   ```
   ```bash
   databricks bundle deploy
   ```