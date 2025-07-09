from dagster import Definitions

from czid_workflow.assets import all_assets
from czid_workflow.jobs import fastq_processing_job
from czid_workflow.sensors import fastq_run_detector
from czid_workflow.io_managers import BatchFastqIOManager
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
        "batch_fastq_io_manager": BatchFastqIOManager(
            output_resource={"_type": "fastq_output_location"}
        ),
        "czid_workflows": CzidWorkflowsResource.configure_at_launch(),
    },
)