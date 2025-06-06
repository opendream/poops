from dagster import Definitions

from poops_middleware.assets import all_assets
from poops_middleware.assets.virus_host_database import (
    virus_host_raw_data,
    virus_host_processed_data,
    virus_host_filtered_data,
    virus_host_lookup,
)
from poops_middleware.io_managers import BatchCSVIOManager
from poops_middleware.io_managers.postgres_io_manager import (
    postgres_io_manager,
    postgres_query_io_manager,
)
from poops_middleware.jobs import taxonomic_data_integration_job
from poops_middleware.jobs.virus_host_sync_job import virus_host_sync_job
from poops_middleware.resources import (
    OutputDataLocationResource,
    TaxonomicDataLocationResource,
)
from poops_middleware.resources.postgres_resource import PostgreSQLResource
from poops_middleware.sensors import taxonomic_sampling_detector

# Combine all assets including virus-host database assets
virus_host_assets = [
    virus_host_raw_data,
    virus_host_processed_data,
    virus_host_filtered_data,
    virus_host_lookup,
]

defs = Definitions(
    assets=all_assets + virus_host_assets,
    jobs=[taxonomic_data_integration_job, virus_host_sync_job],
    sensors=[taxonomic_sampling_detector],
    resources={
        "taxonomic_data_location": TaxonomicDataLocationResource(),
        "output_data_location": OutputDataLocationResource.configure_at_launch(),
        "postgres": PostgreSQLResource(),
        "batch_csv_io_manager": BatchCSVIOManager(
            output_resource={"_type": "output_data_location"}
        ),
        "postgres_io_manager": postgres_io_manager,
        "postgres_query_io_manager": postgres_query_io_manager,
    },
)
