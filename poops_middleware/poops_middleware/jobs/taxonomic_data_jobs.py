from dagster import AssetSelection, define_asset_job

from ..assets.combined_taxonomic_data import combined_taxonomic_data
from ..assets.filtered_species_data import filtered_species_data
from ..assets.virus_host_database import virus_host_raw_data

# Define an asset job that materializes the combined_taxonomic_data asset
# This job will now be partitioned by batch

taxonomic_data_integration_job = define_asset_job(
    name="taxonomic_data_integration_job",
    selection=AssetSelection.keys(
        "combined_taxonomic_data",
        "sequencing_summary_metrics",
        "virus_host_raw_data",
    ).downstream(),
)
