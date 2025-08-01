from dagster import Definitions

from mgs_analysis_workflow.assets import all_assets
from mgs_analysis_workflow.assets.ai_decision import ai_decision
from mgs_analysis_workflow.assets.pathogen_classification import pathogen_classification_asset
from mgs_analysis_workflow.assets.positive_detection_asset import positive_detection_asset
from mgs_analysis_workflow.assets.filtered_unknown_pathogen_asset import filtered_unknown_pathogen_asset
from mgs_analysis_workflow.assets.filtered_fasta_sequences_asset import filtered_fasta_sequences_asset
from mgs_analysis_workflow.assets.report_generator import report_generator
from mgs_analysis_workflow.assets.virus_host_database import (
    virus_host_filtered_data,
    virus_host_lookup,
    virus_host_processed_data,
    virus_host_raw_data,
)
from mgs_analysis_workflow.io_managers import BatchCSVIOManager, BatchFastaIOManager
from mgs_analysis_workflow.jobs import taxonomic_data_integration_job, virus_host_data_job
from mgs_analysis_workflow.resources import (
    OpenAIResource,
    OutputDataLocationResource,
    TaxonomicDataLocationResource,
    ReportConfigResource,
)
from mgs_analysis_workflow.sensors import taxonomic_sampling_detector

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
