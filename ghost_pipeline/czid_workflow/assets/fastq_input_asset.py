import os
from dagster import asset, AssetExecutionContext
from typing import List

from czid_workflow.partitions import fastq_run_partitions
from czid_workflow.resources import FastqDataLocationResource


@asset(
    partitions_def=fastq_run_partitions,
    required_resource_keys={"fastq_data_location"},
    io_manager_key="fastq_input_io_manager"
)
def fastq_input_files(context: AssetExecutionContext) -> List[str]:
    """
    Asset that identifies and validates FASTQ input files for a run.
    Returns list of file paths for processing.
    
    Note: The CzidWorkflowsResource expects exactly 2 FASTQ files (R1 and R2)
    for paired-end sequencing data, so this asset will identify and return 
    the paired files.
    """
    fastq_data_location = context.resources.fastq_data_location
    run_id = context.partition_key
    
    # Get FASTQ files for this run
    fastq_files = fastq_data_location.get_fastq_files(run_id)
    
    if not fastq_files:
        raise ValueError(f"No FASTQ files found for run: {run_id}")
    
    # Identify paired-end FASTQ files (R1 and R2)
    r1_files = []
    r2_files = []
    
    # Common patterns for R1 and R2 file naming
    r1_patterns = ['_R1', '_r1', '.R1', '.r1', '_1']
    r2_patterns = ['_R2', '_r2', '.R2', '.r2', '_2']
    
    for file_path in fastq_files:
        filename = os.path.basename(file_path)
        
        # Check if this is an R1 file
        is_r1 = any(pattern in filename for pattern in r1_patterns)
        
        # Check if this is an R2 file
        is_r2 = any(pattern in filename for pattern in r2_patterns)
        
        if is_r1:
            r1_files.append(file_path)
        elif is_r2:
            r2_files.append(file_path)
        else:
            context.log.warning(f"Couldn't determine if file is R1 or R2: {file_path}")
    
    context.log.info(f"Found {len(r1_files)} R1 files and {len(r2_files)} R2 files for run {run_id}")
    
    # Validate we have at least one pair of files
    if not r1_files or not r2_files:
        raise ValueError(f"Missing R1 or R2 files for run: {run_id}")
    
    # Match R1 and R2 files based on file name patterns
    paired_files = []
    for r1_file in r1_files:
        # Extract sample name from R1 file
        r1_basename = os.path.basename(r1_file)
        sample_name = None
        
        # Extract sample name by removing R1 pattern
        for pattern in r1_patterns:
            if pattern in r1_basename:
                sample_name = r1_basename.split(pattern)[0]
                break
        
        if not sample_name:
            context.log.warning(f"Couldn't extract sample name from R1 file: {r1_file}")
            continue
        
        # Find matching R2 file
        matching_r2 = None
        for r2_file in r2_files:
            r2_basename = os.path.basename(r2_file)
            
            # Check if this R2 file matches the sample name
            if r2_basename.startswith(sample_name):
                matching_r2 = r2_file
                break
        
        if matching_r2:
            # Validate both files exist and are readable
            if (os.path.exists(r1_file) and os.access(r1_file, os.R_OK) and
                os.path.exists(matching_r2) and os.access(matching_r2, os.R_OK)):
                paired_files = [r1_file, matching_r2]
                context.log.info(f"Using paired files for sample {sample_name}:")
                context.log.info(f"  R1: {os.path.basename(r1_file)}")
                context.log.info(f"  R2: {os.path.basename(matching_r2)}")
                
                # Only process one pair of files for now (the first valid pair we find)
                break
        else:
            context.log.warning(f"Couldn't find matching R2 file for R1: {r1_file}")
    
    if not paired_files:
        raise ValueError(f"No valid paired FASTQ files found for run: {run_id}")
    
    return paired_files