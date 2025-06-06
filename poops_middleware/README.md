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

3. Set up PostgreSQL database:

   Create a PostgreSQL database for the project. The pipeline uses PostgreSQL to store reference databases like virus-host associations.

4. Copy the example environment file and edit as needed:

   ```bash
   cp .env.sample .env
   # Edit .env to configure paths and database connection
   ```

   The `.env` file is required to configure environment variables including:
   - `SAMPLING_MONITORING_DIR`: Directory containing your sampling data
   - `SAMPLING_OUTPUT_DIR`: Directory for processed output
   - PostgreSQL connection parameters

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
   SAMPLING_OUTPUT_DIR=/Users/youruser/projects/poops/output
   
   # PostgreSQL Configuration
   POSTGRES_HOST=localhost
   POSTGRES_PORT=5432
   POSTGRES_DB=poops
   POSTGRES_USER=postgres
   POSTGRES_PASSWORD=your_password
   ```

5. Initialize the virus-host reference database (first time only):

   ```bash
   poetry run dagster job execute --job virus_host_sync_job
   ```

   This downloads and loads the virus-host database from virushostdb into your PostgreSQL database.

6. Start Dagster:
   ```bash
   poetry run dagster dev
   ```

## Assets and Sensor Overview

### Assets

#### Taxonomic Data Processing
- **combined_taxonomic_data**: Reads all CSV files in a specified directory, each representing a taxonomic classification report for a sample. It combines these into a single DataFrame, adding a `sample_name` column for traceability. Each CSV processed is materialized as an asset event with metadata about its rows and columns.

- **merged_taxonomic_data**: Merges the combined taxonomic data with sample metadata (such as base sample and library preparation method). This enriches the data for downstream filtering and analysis.

- **filtered_species_data**: Filters the merged taxonomic data to retain only high-quality, species-level results. It applies criteria such as minimum read counts, alignment length, and excludes phage hits and samples lacking metadata.

#### Virus-Host Reference Database
- **virus_host_raw_data**: Loads raw virus-host association data from PostgreSQL database
- **virus_host_processed_data**: Cleans and standardizes the virus-host data for analysis
- **virus_host_filtered_data**: Filters virus-host data for target species (Human, Pig, Chicken)
- **virus_host_lookup**: Creates an aggregated lookup table with consolidated host information per virus

### Sensor

- **taxonomic_sampling_detector**: Monitors a configured directory for new subdirectories matching the pattern `SamplingYYMMDD`. When a new sampling directory is detected, it triggers the pipeline to process the taxonomic CSVs within. The sensor uses a cursor to ensure each directory is processed only once, enabling automated and incremental data ingestion.

### Jobs

- **taxonomic_data_integration_job**: Processes new taxonomic classification data from CZID exports
- **virus_host_sync_job**: Downloads and syncs the virus-host database from external sources to PostgreSQL (run periodically to keep reference data up-to-date)

## Reference Database Management

The pipeline includes integration with the Virus-Host Database from KEGG, which provides comprehensive virus-host associations. The database is automatically downloaded and synchronized using the `virus_host_sync_job`.

### Sync Schedule
Run the sync job periodically (weekly/monthly) to keep the reference database current:
```bash
poetry run dagster job execute --job virus_host_sync_job
```

These components work together to automate the ingestion, enrichment, and filtering of taxonomic classification data, making the pipeline robust and ready for downstream applications.
