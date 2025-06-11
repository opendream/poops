# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is the `poops_middleware` project, a Dagster-based data pipeline that processes taxonomic classification reports from CZID (Chan Zuckerberg ID). The workflow processes Illumina sequencing data exported from CZID, combining multiple sample CSVs, merging with metadata, and filtering for high-quality species-level results.

## Development Commands

### Setup and Running
```bash
# Install dependencies
poetry install

# Set up environment
cp .env.sample .env
# Edit .env to set SAMPLING_MONITORING_DIR and SAMPLING_OUTPUT_DIR paths

# Start Dagster development server
poetry run dagster dev
```

### Common Development Tasks
```bash
# Run Dagster with specific configuration
poetry run dagster dev -w workspace.yaml

# List all assets
poetry run dagster asset list

# Materialize specific assets
poetry run dagster asset materialize -a combined_taxonomic_data
```

## Architecture

### Key Components

1. **Partitioning Strategy**: Uses batch partitions (`batch_partitions`) where each batch corresponds to a sampling directory (e.g., `Sampling000002`).

2. **Asset Pipeline**:
   - `combined_taxonomic_data`: Reads all CSV files from a batch directory, combines them with sample names
   - `merged_taxonomic_data`: Merges with metadata (base sample, library prep method)
   - `filtered_species_data`: Filters for high-quality, species-level results

3. **Custom IO Manager**: `BatchCSVIOManager` handles partitioned CSV file storage:
   - Input: `samples/SamplingYYMMDD/*.csv`
   - Output: `processed_samples/SamplingYYMMDD/{asset_name}.csv`

4. **Sensor**: `taxonomic_sampling_detector` monitors for new `SamplingYYMMDD` directories and triggers processing

### Resource Configuration

- `TaxonomicDataLocationResource`: Provides input directory path from `SAMPLING_MONITORING_DIR`
- `OutputDataLocationResource`: Provides output directory path from `SAMPLING_OUTPUT_DIR`
- Both use `configure_at_launch()` for runtime configuration

### Directory Structure
```
samples/                    # Input directory (SAMPLING_MONITORING_DIR)
  Sampling000002/
    NC1.csv
    S2.csv
    ...
processed_samples/          # Output directory (SAMPLING_OUTPUT_DIR)
  Sampling000002/
    combined_taxonomic_data.csv
    merged_taxonomic_data.csv
    filtered_species_data.csv
```

## Important Implementation Details

1. **Partitioned Assets**: All assets use `partitions_def=batch_partitions` and `io_manager_key="batch_csv_io_manager"`

2. **Sensor Logic**: 
   - Uses cursor to track processed directories
   - Dynamically adds new partitions when detected
   - Triggers job with specific partition key

3. **Data Processing**:
   - Handles both regular samples (e.g., `S2.csv`) and metadata samples (e.g., `S2_M.csv`)
   - Filters based on: min 5 reads, min 50bp alignment, excludes phages, requires metadata

4. **Error Handling**: Assets check for missing directories and empty dataframes before processing

## Testing Considerations

Currently no formal test suite exists. When testing:
- Use sample data in the `samples/` directory
- Monitor Dagster UI for asset materialization status
- Check output in `processed_samples/` directory