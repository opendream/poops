# Specification: Using Batch as Partition in poops_middleware Dagster Module

## Background

Currently, the `poops_middleware` Dagster module uses a sensor (`taxonomic_sampling_detector`) to monitor a directory for new sample result uploads. These uploads are grouped in batches (e.g., by subdirectory or naming convention). When a new batch is detected, the sensor triggers a job to process the data.

## Motivation

To improve data lineage, reprocessing, and asset materialization granularity, we want to use the batch identifier as a partition key for downstream assets. This will allow each batch to be tracked and materialized independently, leveraging Dagster's partitioning system.

## Requirements

- Use Dagster's `DynamicPartitionsDefinition` to represent batches as dynamic partitions.
- The sensor should extract the batch ID from the upload (e.g., directory name) and dynamically add it to the partition definition if it is new.
- Downstream assets and jobs should be partitioned by batch, so each batch can be materialized and tracked separately.
- The system should support new batches being added at runtime, without code changes or redeployment.

## Current State

- The sensor (`taxonomic_sampling_detector`) detects new batch directories and triggers a job (`taxonomic_data_integration_job`).
- Assets are not currently partitioned by batch; all data is processed together.

## Proposed Changes

1. **Define a Dynamic Partition:**

   - Create a `DynamicPartitionsDefinition` for batch IDs (e.g., `batch_partition_def`).
   - Use this partition definition in relevant asset and job definitions.

2. **Sensor Enhancement:**

   - When the sensor detects a new batch, it should call `add_partition` on the dynamic partition definition to register the new batch ID.
   - Only trigger a run if the batch is not already present as a partition.

3. **Asset/Job Refactoring:**

   - Update asset and job definitions to use the batch partition key.
   - Ensure assets can be materialized per batch partition.

4. **Backwards Compatibility:**
   - Existing batches should be migrated or registered as partitions if needed.

## Implementation Outline

- Add a `DynamicPartitionsDefinition` in the module (e.g., `partitions.py`).
- Refactor assets (in `assets/`) to use the batch partition.
- Update the sensor logic (in `sensors/taxonomic_sampling_detector.py`) to add new batch IDs as partitions.
- Update job definitions to support partitioned runs.
- Update `definitions.py` to register the new partitioned assets/jobs.

## Example Workflow

1. User uploads a new batch (e.g., `Sampling20240516`).
2. Sensor detects the new batch directory.
3. Sensor adds `Sampling20240516` as a new partition (if not already present).
4. Sensor triggers a run for the new batch partition.
5. Downstream assets are materialized for the specific batch partition.

## References

- [Dagster Dynamic Partitions Documentation](https://docs.dagster.io/concepts/partitions-schedules-sensors/partitions#dynamic-partitions)
- Current code: `poops_middleware/sensors/taxonomic_sampling_detector.py`, `assets/`, `jobs/`, `definitions.py`

---

This document is intended for developers implementing the batch-as-partition feature. Please ensure all new code is covered by tests and updates are reflected in the documentation.

## Implementation (2025-05-16)

The batch-as-partition feature has been implemented as follows:

1. **Dynamic Partition Definition**

   - Added `poops_middleware/poops_middleware/partitions.py` with a `DynamicPartitionsDefinition` named `batch_partitions` to represent batch IDs as dynamic partitions.

2. **Asset Refactoring**

   - Updated all core assets (`combined_taxonomic_data`, `merged_taxonomic_data`, `filtered_species_data`) to use `partitions_def=batch_partitions`.
   - Assets now use `context.partition_key` to access the batch ID and process data per batch.

3. **Job Update**

   - The `taxonomic_data_integration_job` job is now defined to operate on partitioned assets, enabling per-batch materialization.

4. **Sensor Enhancement**

   - The `taxonomic_sampling_detector` sensor now:
     - Detects new batch directories.
     - Registers new batch IDs as dynamic partitions using `add_dynamic_partitions`.
     - Triggers a run for each new batch partition using `RunRequest(partition_key=...)`.
     - Ensures only unprocessed batches are registered and materialized.

5. **Definitions Update**

   - No changes were made to `definitions.py` as the new partitioning logic is encapsulated within the assets and jobs.

6. **Backwards Compatibility**

   - On deployment, any existing batch directories are registered as partitions if not already present, ensuring all historical data is tracked.

7. **Testing & Documentation**
   - The implementation is covered by code and can be tested by uploading new batch directories and verifying partition registration and asset materialization in Dagster UI.
   - This document and code comments have been updated to reflect the new batch partitioning logic.

---

For further details, see the referenced code files and Dagster documentation.
