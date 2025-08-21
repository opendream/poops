import os

from dagster import RunRequest, SensorResult, sensor

from ..jobs.taxonomic_data_jobs import taxonomic_data_integration_job
from ..partitions import batch_partitions
from ..resources.taxonomic_data_location import TaxonomicDataLocationResource


# Sensor to detect new taxonomic sampling directories
@sensor(
    job=taxonomic_data_integration_job,
    minimum_interval_seconds=60,  # Check every minute, adjust as needed
)
def taxonomic_sampling_detector(
    context, taxonomic_data_location: TaxonomicDataLocationResource
):
    """
    Sensor that monitors a directory for new subdirectories and triggers a job 
    to process taxonomic CSV files in those directories.
    """
    # Get the monitoring directory from the resource
    monitoring_dir = taxonomic_data_location.get_directory_path()
    context.log.info(f"Monitoring directory for taxonomic data: {monitoring_dir}")

    # Ensure monitoring directory exists
    if not os.path.isdir(monitoring_dir):
        return SensorResult(
            skip_reason=f"Monitoring directory {monitoring_dir} does not exist"
        )

    # Check if files are directly in the monitoring directory
    files = os.listdir(monitoring_dir)
    has_csv_files = any(filename.lower().endswith('.csv') for filename in files)
    has_fasta_files = any(filename.lower().endswith(('.fasta', '.fa')) for filename in files)
    
    # If relevant files are directly in the monitoring directory, use it as a single batch
    if has_csv_files or has_fasta_files:
        context.log.info("Found relevant files directly in monitoring directory")
        # Use the base directory name instead of a hardcoded "direct" name
        dir_name = os.path.basename(monitoring_dir)
        if not dir_name:  # Handle case where monitoring_dir ends with a slash
            dir_name = os.path.basename(os.path.dirname(monitoring_dir))
        sampling_dirs = [dir_name]
        # Store the monitoring directory itself for processing
        direct_processing = True
    else:
        # Find all subdirectories in the monitoring directory that might contain relevant files
        context.log.info("Looking for relevant files in subdirectories")
        sampling_dirs = []
        for item in os.listdir(monitoring_dir):
            item_path = os.path.join(monitoring_dir, item)
            if os.path.isdir(item_path):
                sampling_dirs.append(item)
        direct_processing = False

    # No directories or files found
    if not sampling_dirs:
        return SensorResult(skip_reason="No sample directories or files found")

    # Sort directories by name for consistent processing order
    sampling_dirs.sort()

    # Get last processed directory from cursor
    last_processed = context.cursor or ""
    context.log.info(f"Last processed directory: {last_processed or 'None'}")

    # Get known batch partitions
    known_batches = context.instance.get_dynamic_partitions("batch")
    new_batches = set(sampling_dirs) - set(known_batches)

    # Register new batch directories as dynamic partitions
    if new_batches:
        context.instance.add_dynamic_partitions("batch", list(new_batches))

    # Find the next directory to process
    run_requests = []
    next_cursor = last_processed

    for dir_name in sampling_dirs:
        # Skip if we've already processed this directory or earlier ones
        if dir_name <= last_processed:
            continue

        # Only trigger a run if this batch is new (not already processed as a partition)
        if dir_name not in known_batches:
            # If files are directly in monitoring directory, use that path
            if direct_processing:
                dir_path = monitoring_dir
                # We already checked for CSV/FASTA files above
                has_csv_files = any(filename.lower().endswith('.csv') for filename in files)
                has_fasta_files = any(filename.lower().endswith(('.fasta', '.fa')) for filename in files)
                
                # Log the actual path being used
                context.log.info(f"Using base directory for processing: {dir_path}")
            else:
                dir_path = os.path.join(monitoring_dir, dir_name)
                # Check if the directory contains CSV files or FASTA files
                subdir_files = os.listdir(dir_path)
                has_csv_files = any(filename.lower().endswith('.csv') for filename in subdir_files)
                has_fasta_files = any(filename.lower().endswith(('.fasta', '.fa')) for filename in subdir_files)
            
            if not (has_csv_files or has_fasta_files):
                context.log.info(f"Skipping {dir_name} - no CSV or FASTA files found")
                continue
                
            file_types = []
            if has_csv_files:
                file_types.append("CSV")
            if has_fasta_files:
                file_types.append("FASTA")
                
            context.log.info(f"Found sample data with {' and '.join(file_types)} files in {dir_name}")

            # Create a run request for this directory
            run_requests.append(
                RunRequest(
                    run_key=f"sample_data_{dir_name}",
                    partition_key=dir_name,
                    run_config={
                        "ops": {
                            "process_cz_data": {
                                "config": {"directory_path": dir_path}
                            },
                            "sequencing_summary_metrics": {
                                "config": {"directory_path": dir_path}
                            },
                        }
                    },
                    tags={"sample_data_location": dir_path},
                )
            )

            # Update next cursor to this directory
            next_cursor = dir_name

    # If we found new directories to process, update the cursor
    if run_requests:
        context.log.info(
            f"Generated {len(run_requests)} run requests, updating cursor to {next_cursor}"
        )
        return SensorResult(run_requests=run_requests, cursor=next_cursor)
    else:
        return SensorResult(
            skip_reason=f"No new sample directories with CSV or FASTA files found after {last_processed}"
        )
