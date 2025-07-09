import os
from dagster import asset, AssetExecutionContext
from typing import List

from czid_workflow.partitions import fastq_run_partitions
from czid_workflow.resources import FastqDataLocationResource


@asset(
    partitions_def=fastq_run_partitions,
    required_resource_keys={"fastq_data_location"},
    io_manager_key="batch_fastq_io_manager"
)
def fastq_input_files(context: AssetExecutionContext) -> List[str]:
    """
    Asset that identifies and validates FASTQ input files for a run.
    Returns list of file paths for processing.
    """
    fastq_data_location = context.resources.fastq_data_location
    run_id = context.partition_key
    
    # Get FASTQ files for this run
    fastq_files = fastq_data_location.get_fastq_files(run_id)
    
    if not fastq_files:
        raise ValueError(f"No FASTQ files found for run: {run_id}")
    
    # Validate files exist and are readable
    validated_files = []
    for file_path in fastq_files:
        if os.path.exists(file_path) and os.access(file_path, os.R_OK):
            validated_files.append(file_path)
            context.log.info(f"Validated FASTQ file: {file_path}")
        else:
            context.log.warning(f"Cannot access FASTQ file: {file_path}")
    
    if not validated_files:
        raise ValueError(f"No accessible FASTQ files found for run: {run_id}")
    
    context.log.info(f"Found {len(validated_files)} FASTQ files for run {run_id}")
    return validated_files