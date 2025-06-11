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
   # Edit .env to configure paths
   ```

   The `.env` file is required to configure environment variables:
   - `SAMPLING_MONITORING_DIR`: Directory containing your sampling data
   - `SAMPLING_OUTPUT_DIR`: Directory for processed output
   - `OPENAI_API_KEY`: OpenAI API key for pathogen classification (optional)

   ### Expected Structure for `SAMPLING_MONITORING_DIR`

   The directory specified by `SAMPLING_MONITORING_DIR` should contain one or more subdirectories named with the pattern `SamplingYYMMDD` (e.g., `Sampling000002`). Each of these subdirectories should contain:
   - CSV files exported from CZID, named by sample (e.g., `S2.csv`, `S2_M.csv`, etc.)
   - A `sequencing_summary_metrics.csv` file containing quality control metrics from CZID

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
       sequencing_summary_metrics.csv
   ```

   In your `.env` file, you might set:

   ```
   SAMPLING_MONITORING_DIR=/Users/youruser/projects/poops/samples
   SAMPLING_OUTPUT_DIR=/Users/youruser/projects/poops/output
   ```

4. Start Dagster:
   ```bash
   poetry run dagster dev
   ```

## Assets and Sensor Overview

### Assets

#### Taxonomic Data Processing
- **combined_taxonomic_data**: Reads all CSV files in a specified directory, each representing a taxonomic classification report for a sample. It combines these into a single DataFrame, adding a `sample_name` column for traceability. Each CSV processed is materialized as an asset event with metadata about its rows and columns.

- **sequencing_summary_metrics**: Loads sequencing quality control metrics from CZID's `sequencing_summary_metrics.csv` file. This includes total reads, water control status, and other QC metrics used for filtering low-quality samples.

- **merged_taxonomic_data**: Merges the combined taxonomic data with sample metadata (such as base sample and library preparation method). This enriches the data for downstream filtering and analysis.

- **filtered_species_data**: Filters the merged taxonomic data to retain only high-quality, virus species-level results. It applies quality control filters (minimum 1M total reads, excludes water controls) and taxonomic filters (viruses only, species-level, non-phage). Samples without metadata are also excluded.

#### Virus-Host Reference Database
- **virus_host_raw_data**: Downloads and loads raw virus-host association data from virushostdb
- **virus_host_processed_data**: Cleans and standardizes the virus-host data for analysis
- **virus_host_filtered_data**: Filters virus-host data for target species (Human, Pig, Chicken)
- **virus_host_lookup**: Creates an aggregated lookup table with consolidated host information per virus

#### Pathogen Classification
- **pathogen_classifier_asset**: Multi-asset that splits filtered species data into known and unknown pathogens
  - **known_pathogen_asset**: Species with matches in the virus-host reference database (includes host information)
  - **unknown_pathogen_asset**: Species with no reference database matches (potential novel pathogens)

- **positive_detection_asset**: Identifies pathogens that meet the minimum positive inclusion criteria
  - Filters known pathogens based on sequencing quality metrics and alignment statistics
  - Adds decision (1=positive), confidence (H=high), and source metadata
  - Outputs: sample_name, base_sample, tax_id, name, category, decision, confidence, source

- **pathogen_classification_llm**: Uses OpenAI GPT-4 to analyze positive pathogen detections
  - Evaluates each detection to determine if it's a true positive, false positive, or ambiguous
  - Considers sequencing metrics, alignment quality, and contextual metadata
  - Processes detections in batches of 10 to minimize API calls
  - Provides confidence scores, risk assessment, and actionable recommendations
  - Outputs include: final_call, detection confidence scores, risk level, and rationale

### Sensor

- **taxonomic_sampling_detector**: Monitors a configured directory for new subdirectories matching the pattern `SamplingYYMMDD`. When a new sampling directory is detected, it triggers the pipeline to process the taxonomic CSVs within. The sensor uses a cursor to ensure each directory is processed only once, enabling automated and incremental data ingestion.

### Jobs

- **taxonomic_data_integration_job**: Processes new taxonomic classification data from CZID exports
- **virus_host_data_job**: Downloads and processes the virus-host reference database from virushostdb

## Reference Database Management

The pipeline includes integration with the Virus-Host Database from KEGG, which provides comprehensive virus-host associations. The database is automatically downloaded and processed using the `virus_host_data_job`.

### Manual Database Refresh
To manually refresh the virus-host reference database:
```bash
poetry run dagster job execute --job virus_host_data_job
```

## Pipeline Data Flow

The complete data processing pipeline follows this flow:

```mermaid
graph TD
    A[Sampling Directory<br/>CSV Files + QC Metrics] --> B[combined_taxonomic_data]
    A --> C[sequencing_summary_metrics]
    
    B --> D[merged_taxonomic_data]
    C --> E[filtered_species_data]
    D --> E
    
    E --> F[pathogen_classifier]
    K --> F
    
    G[virushostdb.genome.jp] --> H[virus_host_raw_data]
    H --> I[virus_host_processed_data]
    I --> J[virus_host_filtered_data]
    J --> K[virus_host_lookup]
    
    F --> L[known_pathogen_asset]
    F --> M[unknown_pathogen_asset]
    L --> N[positive_detection_asset]
    N --> O[pathogen_classification_llm]
    L --> O
    
    style A fill:#f9f,stroke:#333,stroke-width:2px
    style L fill:#9f9,stroke:#333,stroke-width:2px
    style M fill:#9f9,stroke:#333,stroke-width:2px
    style N fill:#9f9,stroke:#333,stroke-width:2px
    style O fill:#9ff,stroke:#333,stroke-width:2px
```

1. **Data Ingestion**: Raw CZID exports are combined and enriched with metadata
2. **Quality Control**: Sequencing metrics are loaded to identify high-quality samples
3. **Quality Filtering**: Virus species-level results are filtered using QC metrics and taxonomic criteria
4. **Reference Integration**: Virus-host database provides pathogen context
5. **Pathogen Classification**: Species are classified as known or unknown pathogens
6. **Positive Detection**: Known pathogens are further filtered by inclusion criteria to identify positive detections
7. **LLM Analysis**: OpenAI GPT-4 evaluates positive detections to determine true/false positives with risk assessment
8. **Output**: Structured datasets with actionable recommendations ready for downstream analysis

These components work together to automate the ingestion, enrichment, and filtering of taxonomic classification data, making the pipeline robust and ready for downstream applications.
