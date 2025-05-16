from dagster import Definitions

from poops_middleware.assets import all_assets
from poops_middleware.assets.filtered_species_data import filtered_species_data
from poops_middleware.jobs import taxonomic_data_integration_job
from poops_middleware.resources.taxonomic_data_location import (
    TaxonomicDataLocationResource,
)
from poops_middleware.sensors.taxonomic_sampling_detector import (
    taxonomic_sampling_detector,
)

defs = Definitions(
    assets=all_assets + [filtered_species_data],
    jobs=[taxonomic_data_integration_job],
    sensors=[taxonomic_sampling_detector],
    resources={"taxonomic_data_location": TaxonomicDataLocationResource()},
)
