from dagster import Definitions

from poops_middleware.assets import all_assets
from poops_middleware.assets.ai_decision import ai_decision
from poops_middleware.assets.pathogen_classification import pathogen_classification_asset
from poops_middleware.assets.positive_detection_asset import positive_detection_asset
from poops_middleware.assets.filtered_unknown_pathogen_asset import filtered_unknown_pathogen_asset
from poops_middleware.assets.filtered_fasta_sequences_asset import filtered_fasta_sequences_asset
from poops_middleware.assets.report_generator import report_generator
from poops_middleware.assets.virus_host_database import (
    virus_host_filtered_data,
    virus_host_lookup,
    virus_host_processed_data,
    virus_host_raw_data,
)
from poops_middleware.io_managers import BatchCSVIOManager, BatchFastaIOManager
from poops_middleware.jobs import taxonomic_data_integration_job, virus_host_data_job
from poops_middleware.resources import (
    OpenAIResource,
    OutputDataLocationResource,
    TaxonomicDataLocationResource,
    ReportConfigResource,
)
from poops_middleware.sensors import taxonomic_sampling_detector

# Combine all assets including virus-host database and pathogen classifier assets
virus_host_assets = [
    virus_host_raw_data,
    virus_host_processed_data,
    virus_host_filtered_data,
    virus_host_lookup,
]

pathogen_assets = [
    pathogen_classification_asset,
    positive_detection_asset,
    ai_decision,
    filtered_unknown_pathogen_asset,
    filtered_fasta_sequences_asset,
    report_generator,
]

defs = Definitions(
    assets=all_assets + virus_host_assets + pathogen_assets,
    jobs=[taxonomic_data_integration_job, virus_host_data_job],
    sensors=[taxonomic_sampling_detector],
    resources={
        "taxonomic_data_location": TaxonomicDataLocationResource(),
        "output_data_location": OutputDataLocationResource.configure_at_launch(),
        "batch_csv_io_manager": BatchCSVIOManager(
            output_resource={"_type": "output_data_location"}
        ),
        "batch_fasta_io_manager": BatchFastaIOManager(
            output_resource={"_type": "output_data_location"}
        ),
        "openai_client": OpenAIResource.configure_at_launch(),
        "report_config": ReportConfigResource.configure_at_launch(),
    },
)
