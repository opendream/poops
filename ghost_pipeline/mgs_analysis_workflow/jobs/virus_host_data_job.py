from dagster import define_asset_job

from ..assets.virus_host_database import (
    virus_host_raw_data,
    virus_host_processed_data,
    virus_host_filtered_data,
    virus_host_lookup,
)


virus_host_data_job = define_asset_job(
    name="virus_host_data_job",
    description="Sync virus-host database by materializing all virus-host assets",
    selection=[
        virus_host_raw_data,
        virus_host_processed_data,
        virus_host_filtered_data,
        virus_host_lookup,
    ]
)