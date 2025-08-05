from dagster import Definitions

from mgs_analysis_workflow.assets import all_assets
from mgs_analysis_workflow.assets.ai_decision_known import ai_decision_known
from mgs_analysis_workflow.assets.ai_decision_unknown import ai_decision_unknown
from mgs_analysis_workflow.assets.pathogen_classification import pathogen_classification_asset
from mgs_analysis_workflow.assets.filter_known_pathogens import filter_known_pathogens
from mgs_analysis_workflow.assets.filter_unknown_pathogens import filter_unknown_pathogens
from mgs_analysis_workflow.assets.filter_contigs_unknown import filter_contigs_unknown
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
    filter_known_pathogens,
    ai_decision_known,
    ai_decision_unknown,
    filter_unknown_pathogens,
    filter_contigs_unknown,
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
