import os
import re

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
    Sensor that monitors a directory for new subdirectories matching the pattern SamplingYYMMDD
    and triggers a job to process taxonomic CSV files in those directories.
    """
    # Get the monitoring directory from the resource
    monitoring_dir = taxonomic_data_location.get_directory_path()
    context.log.info(f"Monitoring directory for taxonomic data: {monitoring_dir}")

    # Ensure monitoring directory exists
    if not os.path.isdir(monitoring_dir):
        return SensorResult(
            skip_reason=f"Monitoring directory {monitoring_dir} does not exist"
        )

    # Pattern for sampling directories: SamplingYYMMDD
    pattern = re.compile(r"^Sampling(\d{6,})$")

    # Find all directories matching the pattern
    sampling_dirs = []
    for item in os.listdir(monitoring_dir):
        item_path = os.path.join(monitoring_dir, item)
        if os.path.isdir(item_path) and pattern.match(item):
            sampling_dirs.append(item)

    # No directories found
    if not sampling_dirs:
        return SensorResult(skip_reason="No taxonomic sampling directories found")

    # Sort directories by name to process in chronological order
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
            dir_path = os.path.join(monitoring_dir, dir_name)
            context.log.info(f"Found new taxonomic sampling directory: {dir_name}")

            # Create a run request for this directory
            run_requests.append(
                RunRequest(
                    run_key=f"taxonomic_dir_{dir_name}",
                    partition_key=dir_name,
                    run_config={
                        "ops": {
                            "combined_taxonomic_data": {
                                "config": {"directory_path": dir_path}
                            },
                            "sequencing_summary_metrics": {
                                "config": {"directory_path": dir_path}
                            },
                        }
                    },
                    tags={"taxonomic_sampling_directory": dir_name},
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
            skip_reason=f"No new taxonomic sampling directories found after {last_processed}"
        )
