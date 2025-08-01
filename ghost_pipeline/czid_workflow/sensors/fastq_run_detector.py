import os
from dagster import (
    sensor,
    SensorEvaluationContext,
    RunRequest,
    SkipReason,
    DynamicPartitionsDefinition,
    SensorResult,
)

from czid_workflow.resources import FastqDataLocationResource
from czid_workflow.partitions import fastq_run_partitions
# from czid_workflow.jobs import fastq_processing_job  # Will be resolved at runtime


@sensor(
    job_name="fastq_processing_job",
    required_resource_keys={"fastq_data_location"},
)
def fastq_run_detector(context: SensorEvaluationContext) -> SensorResult:
    """
    Sensor that detects new FASTQ run directories and triggers processing.
    Similar to taxonomic_sampling_detector but for FASTQ files.
    """
    fastq_data_location = context.resources.fastq_data_location
    
    # Log sensor evaluation start
    context.log.info(f"🔍 Starting FASTQ run detection scan...")
    context.log.info(f"📁 Monitoring directory: {fastq_data_location.get_input_dir()}")
    
    # Check if input directory exists
    input_dir = fastq_data_location.get_input_dir()
    if not os.path.exists(input_dir):
        context.log.warning(f"⚠️  Input directory does not exist: {input_dir}")
        return SkipReason(f"Input directory does not exist: {input_dir}")
    
    # Get current run directories
    current_runs = fastq_data_location.list_run_directories()
    context.log.info(f"📂 Found {len(current_runs)} total directories: {current_runs}")
    
    if not current_runs:
        context.log.info("ℹ️  No FASTQ run directories found in input directory")
        return SkipReason("No FASTQ run directories found")
    
    # Get cursor (last processed run)
    cursor = context.cursor
    processed_runs = set()
    if cursor:
        processed_runs = set(cursor.split(","))
        context.log.info(f"📋 Previously processed runs ({len(processed_runs)}): {sorted(processed_runs)}")
    else:
        context.log.info("📋 No previous runs processed (first sensor run)")
    
    # Find new runs
    new_runs = [run for run in current_runs if run not in processed_runs]
    context.log.info(f"🆕 Found {len(new_runs)} new runs: {new_runs}")
    
    if not new_runs:
        context.log.info("✅ No new FASTQ runs detected - all directories already processed")
        return SkipReason("No new FASTQ runs detected")
    
    # Create run requests for new runs
    run_requests = []
    new_partitions = []
    skipped_runs = []
    
    for run_id in new_runs:
        context.log.info(f"🔍 Examining run directory: {run_id}")
        
        # Check if run has FASTQ files
        fastq_files = fastq_data_location.get_fastq_files(run_id)
        context.log.info(f"  📄 Found {len(fastq_files)} FASTQ files in {run_id}")
        
        if fastq_files:
            # Log each FASTQ file found
            for file_path in fastq_files:
                file_name = os.path.basename(file_path)
                file_size = os.path.getsize(file_path) if os.path.exists(file_path) else 0
                context.log.info(f"    - {file_name} ({file_size} bytes)")
            
            # Add partition for this run
            new_partitions.append(run_id)
            
            # Create run request
            run_requests.append(
                RunRequest(
                    run_key=f"fastq_run_{run_id}",
                    partition_key=run_id,
                    tags={
                        "fastq_run": run_id,
                        "fastq_files_count": str(len(fastq_files)),
                        "fastq_files": ",".join([os.path.basename(f) for f in fastq_files])
                    }
                )
            )
            
            context.log.info(f"✅ Queued run {run_id} for processing with {len(fastq_files)} files")
        else:
            skipped_runs.append(run_id)
            context.log.warning(f"⚠️  Skipping run {run_id} - no FASTQ files found")
    
    # Log summary
    context.log.info(f"📊 Processing Summary:")
    context.log.info(f"  - Total directories scanned: {len(current_runs)}")
    context.log.info(f"  - New directories found: {len(new_runs)}")
    context.log.info(f"  - Runs queued for processing: {len(run_requests)}")
    context.log.info(f"  - Runs skipped (no FASTQ files): {len(skipped_runs)}")
    
    if skipped_runs:
        context.log.info(f"  - Skipped runs: {skipped_runs}")
    
    # Update cursor
    updated_processed_runs = processed_runs.union(set(new_runs))
    new_cursor = ",".join(sorted(updated_processed_runs))
    context.log.info(f"💾 Updating cursor with {len(updated_processed_runs)} processed runs")
    
    # Add new partitions to the dynamic partitions definition
    partition_requests = []
    if new_partitions:
        partition_requests.append(
            fastq_run_partitions.build_add_request(new_partitions)
        )
        context.log.info(f"🔧 Adding {len(new_partitions)} new partitions: {new_partitions}")
    
    if run_requests:
        context.log.info(f"🚀 Triggering {len(run_requests)} pipeline runs")
    
    return SensorResult(
        run_requests=run_requests,
        dynamic_partitions_requests=partition_requests,
        cursor=new_cursor
    )