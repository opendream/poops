from dagster import AssetSelection, define_asset_job

from ..assets.combined_taxonomic_data import combined_taxonomic_data

# Define an asset job that materializes the combined_taxonomic_data asset
# This job will now be partitioned by batch

taxonomic_data_integration_job = define_asset_job(
    name="taxonomic_data_integration_job",
    selection=AssetSelection.keys("combined_taxonomic_data").downstream(),
)
