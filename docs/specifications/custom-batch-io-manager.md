# Specification: Custom Batch IOManager for poops_middleware

## Background

After implementing [batch-as-partition](https://docs.dagster.io/concepts/partitions/batch-as-partition), the next step is to ensure that all asset outputs are stored in a dedicated output directory, organized by batch. This will use a custom Dagster IOManager and a configurable resource for output location.

## Motivation

- Separate input (raw sample uploads) from output (processed asset results).
- Enable reproducible, organized, and easily accessible batch outputs.
- Support configuration of output location via environment variable or default.

## Requirements

- Use a `ConfigurableResource` (e.g., `TaxonomicDataLocationResource`) to provide the output directory path, configurable via environment variable (e.g., `SAMPLING_OUTPUT_DIR`).
- Implement a custom IOManager that:
  - Writes asset outputs to the output directory, under a subdirectory for each batch (partition key).
  - Reads asset inputs from the same structure.
  - Uses asset name and partition key to determine file path.
- Directory structure:
  ```
  samples/                # input directory (unchanged)
    SamplingYYYYMMDD/
      ...raw input files...
  processed_samples/      # output directory (configurable)
    SamplingYYYYMMDD/
      combined_taxonomic_data.csv
      merged_taxonomic_data.csv
      filtered_species_data.csv
  ```
- File format for each asset: **CSV** (for easy inspection and pandas compatibility).
- Asset definitions must specify the custom IOManager.
- IOManager must handle partitioned assets using `context.asset_partition_key`.
- Document configuration, file naming, and error handling.

## Implementation Outline

1. **Configurable Output Resource**

   - Create a resource (e.g., `OutputDataLocationResource`) similar to `TaxonomicDataLocationResource`, but for output.
   - Reads output directory from env var (e.g., `SAMPLING_OUTPUT_DIR`), with a sensible default (e.g., `./processed_samples`).

2. **Custom IOManager**

   - Subclass `ConfigurableIOManager`.
   - In `handle_output`, write to `{output_dir}/{partition_key}/{asset_name}.csv` using `pandas.DataFrame.to_csv()`.
   - In `load_input`, read from the same path using `pandas.read_csv()`.
   - Use the output resource to get the base directory.

3. **Asset Updates**

   - Update asset definitions to use the new IOManager and output resource.
   - Set `io_manager_key` for each asset.

4. **Directory Structure**

   - Clearly separate input and output directories.
   - Document the structure and configuration.

5. **Testing & Migration**
   - Test with new and existing batches.
   - Document migration/cleanup for legacy outputs if needed.

## Example Workflow

1. User uploads a new batch to `samples/SamplingYYYYMMDD/`.
2. Sensor detects the batch and triggers processing.
3. Asset outputs are written to `processed_samples/SamplingYYYYMMDD/` by the IOManager as CSV files.
4. Downstream assets read from the output directory as needed.

## References

- [Dagster IOManager Documentation](https://docs.dagster.io/concepts/io-management/io-managers)
- `poops_middleware/resources/taxonomic_data_location.py` (for resource pattern)
- `poops_middleware/assets/` (for asset definitions)

---

This specification describes the requirements and design for a custom batch IOManager that stores asset outputs as CSV files in a configurable, partitioned output directory, supporting easy inspection and pandas compatibility.

## Implementation Status (as of 2025-05-16)

The following steps have been completed:

1. **Configurable Output Resource**

   - Implemented `OutputDataLocationResource` as a `ConfigurableResource` in `poops_middleware/resources/output_data_location.py`.
   - Reads output directory from the `SAMPLING_OUTPUT_DIR` environment variable, with a default of `./processed_samples`.

2. **Custom IOManager**

   - Implemented `BatchCSVIOManager` as a `ConfigurableIOManager` in `poops_middleware/io_managers/batch_csv_io_manager.py`.
   - Handles partitioned asset outputs/inputs as CSV files in the configured output directory, using the partition key and asset name for file paths.

3. **Registration**

   - Registered both the resource and IOManager in `poops_middleware/poops_middleware/definitions.py` using `configure_at_launch` and proper wiring.

4. **Asset Updates**

   - Updated all relevant assets (`combined_taxonomic_data`, `merged_taxonomic_data`, `filtered_species_data`) to use `io_manager_key="batch_csv_io_manager"`.

5. **Directory Structure**
   - Output files are now written to `processed_samples/{partition_key}/{asset_name}.csv` as specified.

Next steps: testing, documentation of migration/cleanup for legacy outputs, and user-facing documentation if needed.
