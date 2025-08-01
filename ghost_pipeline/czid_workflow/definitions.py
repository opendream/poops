from dagster import Definitions

from czid_workflow.assets import all_assets
from czid_workflow.jobs import fastq_processing_job
from czid_workflow.sensors import fastq_run_detector
from czid_workflow.io_managers import (
    FastqInputIOManager,
    MiniwdlResultsIOManager, 
    ProcessedResultsIOManager
)
from czid_workflow.resources import (
    FastqDataLocationResource,
    FastqOutputLocationResource,
    CzidWorkflowsResource
)

# Group assets following the same pattern as poops_middleware
fastq_processing_assets = all_assets

defs = Definitions(
    assets=fastq_processing_assets,
    jobs=[fastq_processing_job],
    sensors=[fastq_run_detector],
    resources={
        "fastq_data_location": FastqDataLocationResource.configure_at_launch(),
        "fastq_output_location": FastqOutputLocationResource.configure_at_launch(),
        "fastq_input_io_manager": FastqInputIOManager(
            output_resource={"_type": "fastq_output_location"}
        ),
        "miniwdl_results_io_manager": MiniwdlResultsIOManager(
            output_resource={"_type": "fastq_output_location"}
        ),
        "processed_results_io_manager": ProcessedResultsIOManager(
            output_resource={"_type": "fastq_output_location"}
        ),
        "czid_workflows": CzidWorkflowsResource.configure_at_launch(),
    },
)