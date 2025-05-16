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

3. Start Dagster:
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
