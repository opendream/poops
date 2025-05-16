# Poops Middleware

This repository contains the data processing pipeline for the Poops project. The pipeline processes taxonomic classification reports exported from CZID (Chan Zuckerberg ID) after sequencing and initial analysis. The workflow is as follows:

1. Upload Illumina sequencing data to CZID.
2. Export the taxonomic classification report for each sample from CZID.
3. Push the exported reports to the Poops middleware for further processing and analysis.

The output of this pipeline is a processed taxonomic classification report ready for downstream applications.

## Setup

1. Install Poetry if you haven't already:

   ```bash
   pip install poetry
   ```

2. Install the dependencies:

   ```bash
   poetry install
   ```

3. Copy the example environment file and edit as needed:

   ```bash
   cp .env.sample .env
   # Edit .env to set the correct SAMPLING_MONITORING_DIR path
   ```

   The `.env` file is required to configure environment variables such as `SAMPLING_MONITORING_DIR`, which specifies the directory containing your sampling data.

   ### Expected Structure for `SAMPLING_MONITORING_DIR`

   The directory specified by `SAMPLING_MONITORING_DIR` should contain one or more subdirectories named with the pattern `SamplingYYMMDD` (e.g., `Sampling000002`). Each of these subdirectories should contain CSV files exported from CZID, named by sample (e.g., `S2.csv`, `S2_M.csv`, etc.).

   Example structure:

   ```
   samples/
     Sampling000002/
       NC1.csv
       NC1_M.csv
       NC2.csv
       NC2_M.csv
       ...
       S2.csv
       S2_M.csv
       S4.csv
       S4_M.csv
       ...
   ```

   In your `.env` file, you might set:

   ```
   SAMPLING_MONITORING_DIR=/Users/youruser/projects/poops/samples
   ```

4. Start Dagster:
   ```bash
   poetry run dagster dev
   ```

## Assets and Sensor Overview

### Assets

- **combined_taxonomic_data**: Reads all CSV files in a specified directory, each representing a taxonomic classification report for a sample. It combines these into a single DataFrame, adding a `sample_name` column for traceability. Each CSV processed is materialized as an asset event with metadata about its rows and columns.

- **merged_taxonomic_data**: Merges the combined taxonomic data with sample metadata (such as base sample and library preparation method). This enriches the data for downstream filtering and analysis.

- **filtered_species_data**: Filters the merged taxonomic data to retain only high-quality, species-level results. It applies criteria such as minimum read counts, alignment length, and excludes phage hits and samples lacking metadata.

### Sensor

- **taxonomic_sampling_detector**: Monitors a configured directory for new subdirectories matching the pattern `SamplingYYMMDD`. When a new sampling directory is detected, it triggers the pipeline to process the taxonomic CSVs within. The sensor uses a cursor to ensure each directory is processed only once, enabling automated and incremental data ingestion.

These components work together to automate the ingestion, enrichment, and filtering of taxonomic classification data, making the pipeline robust and ready for downstream applications.
