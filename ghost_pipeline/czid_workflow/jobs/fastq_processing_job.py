from dagster import define_asset_job

from czid_workflow.assets import all_assets
from czid_workflow.partitions import fastq_run_partitions


# Job for processing FASTQ files through czid-workflows
fastq_processing_job = define_asset_job(
    name="fastq_processing_job",
    selection=all_assets,
    partitions_def=fastq_run_partitions,
    description="Job that processes FASTQ files through czid-workflows pipeline"
)