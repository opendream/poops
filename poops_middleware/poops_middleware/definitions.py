from dagster import Definitions

from poops_middleware.assets import all_assets
from poops_middleware.io_managers import BatchCSVIOManager
from poops_middleware.jobs import taxonomic_data_integration_job
from poops_middleware.resources import (
    OutputDataLocationResource,
    TaxonomicDataLocationResource,
)
from poops_middleware.sensors import taxonomic_sampling_detector

defs = Definitions(
    assets=all_assets,
    jobs=[taxonomic_data_integration_job],
    sensors=[taxonomic_sampling_detector],
    resources={
        "taxonomic_data_location": TaxonomicDataLocationResource(),
        "output_data_location": OutputDataLocationResource.configure_at_launch(),
        "batch_csv_io_manager": BatchCSVIOManager(
            output_resource={"_type": "output_data_location"}
        ),
    },
)
