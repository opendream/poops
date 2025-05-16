from dagster import Definitions

from poops_middleware.assets import filtered_taxonomic_data
from poops_middleware.resources.taxonomic_data_location import (
    TaxonomicDataLocationResource,
)
from poops_middleware.sensors.taxonomic_sampling_detector import (
    taxonomic_sampling_detector,
)
from poops_middleware.taxonomic_data_jobs import taxonomic_data_integration_job

defs = Definitions(
    assets=[filtered_taxonomic_data],
    jobs=[taxonomic_data_integration_job],
    sensors=[taxonomic_sampling_detector],
    resources={"taxonomic_data_location": TaxonomicDataLocationResource()},
)
