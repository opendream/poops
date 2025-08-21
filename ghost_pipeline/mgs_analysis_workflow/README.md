# MGS Analysis Workflow Package

## Overview

The `mgs_analysis_workflow` package is a sophisticated metagenomic analysis pipeline that builds upon the output from the CZID workflow. It enriches taxonomic classifications with reference database information, applies filtering and validation steps, and produces comprehensive reports that highlight pathogen detections with confidence scores.

## Key Features

- **Pathogen Classification**: Identifies potential pathogens by comparing taxonomic IDs against reference databases
- **Contamination Filtering**: Removes common contaminants and lab-specific phages
- **Reference Database Integration**: Uses virus-host database for taxonomic validation
- **AI-Enhanced Analysis**: Leverages LLMs to validate and enrich pathogen detections
- **Batch Processing**: Uses partition-based batch processing for efficient data handling
- **Report Generation**: Creates comprehensive PDF reports with pathogen insights

## Directory Structure

```
mgs_analysis_workflow/
├── assets/                # Dagster assets for each analysis step
│   ├── __init__.py
│   ├── ai_decision_known.py         # LLM analysis for known pathogens
│   ├── ai_decision_unknown.py       # LLM analysis for unknown pathogens
│   ├── contig_blast_executor.py     # Runs BLAST on filtered contigs
│   ├── filter_contigs_unknown.py    # Filters FASTA sequences for unknown pathogens
│   ├── filter_known_pathogens.py    # Filters known pathogen detections
│   ├── filter_taxon_data.py         # Filters taxonomic classification data
│   ├── filter_unknown_pathogens.py  # Filters unknown pathogen detections
│   ├── negative_control_data.py     # Processes negative control data
│   ├── pathogen_classification.py   # Classifies pathogens using reference data
│   ├── process_cz_data.py           # Processes CZID output data
│   ├── report_generator.py          # Generates comprehensive PDF reports
│   ├── sequencing_summary_metrics.py # Calculates sequencing quality metrics
│   └── virus_host_database.py       # Manages virus-host database integration
├── definitions.py         # Dagster component definitions
├── io_managers/           # Custom I/O managers for batch processing
│   ├── __init__.py
│   ├── batch_csv_io_manager.py      # Manages CSV file I/O
│   └── batch_fasta_io_manager.py    # Manages FASTA file I/O
├── jobs/                  # Dagster job definitions
│   ├── __init__.py
│   ├── taxonomic_data_jobs.py       # Jobs for taxonomic data processing
│   └── virus_host_data_job.py       # Job for virus-host database management
├── models/                # Data models and schemas
├── partitions.py          # Defines batch partitioning strategy
├── prompts/               # LLM prompt templates
├── resources/             # Resource definitions
│   ├── __init__.py
│   ├── common_contaminants.py       # Logic for detecting contaminants
│   ├── openai_client.py             # OpenAI API integration
│   ├── output_data_location.py      # Output directory configuration
│   ├── taxonomic_data_location.py   # Input directory configuration
│   └── report_config.py             # Report configuration options
├── sensors/               # Sensors for detecting new data
│   ├── __init__.py
│   └── taxonomic_sampling_detector.py # Detects new sample data
└── templates/             # Report templates
```

## Workflow Process

1. **Data Detection**: The `taxonomic_sampling_detector` sensor monitors for new sample data
2. **Initial Processing**: The `process_cz_data` asset processes the CZID output data
3. **Database Integration**: The `virus_host_lookup` asset compares taxonomic IDs against reference databases
4. **Pathogen Classification**: The `pathogen_classification_asset` identifies potential pathogens
5. **Filtering**: Various filtering assets remove contaminants and categorize pathogens
6. **AI Analysis**: The `ai_decision_known` and `ai_decision_unknown` assets apply LLM-based validation
7. **Contig Analysis**: The `filter_contigs_unknown` asset extracts relevant contig sequences
8. **Report Generation**: The `report_generator` asset creates comprehensive PDF reports

## Configuration

The package requires the following environment variables:

- `MGS_MONITORING_DIR`: Directory to monitor for new sequencing data
- `MGS_OUTPUT_DIR`: Directory for processed outputs and reports
- `OPENAI_API_KEY`: API key for OpenAI services

## Usage

1. **Setup Environment Variables**:
   ```bash
   export MGS_MONITORING_DIR=/path/to/monitoring/directory
   export MGS_OUTPUT_DIR=/path/to/output/directory
   export OPENAI_API_KEY=your-openai-api-key
   ```

2. **Run with Dagster**:
   ```bash
   dagster dev -m ghost_pipeline.mgs_analysis_workflow
   ```

3. **Manual Execution**:
   You can trigger jobs manually through the Dagster UI by navigating to the "Jobs" tab and launching either the `taxonomic_data_integration_job` or `virus_host_data_job`.

## Output Structure

The workflow generates the following outputs in the `MGS_OUTPUT_DIR`:

- **Pathogen Classification Data**: CSV files with taxonomic classifications and confidence scores
- **Filtered Contigs**: FASTA files containing sequences of interest for unknown pathogens
- **AI Analysis Results**: JSON and CSV files with LLM-based pathogen validations
- **PDF Reports**: Comprehensive reports with pathogen insights and recommendations
- **Visualization Data**: Data files for visualization in external tools

## Features in Detail

### Virus-Host Database Integration

The workflow integrates with virus-host databases to validate taxonomic classifications and identify known pathogen-host relationships.

### Contamination Filtering

The `common_contaminants.py` resource provides detection and filtering of common lab contaminants and phages, with support for lightweight mode to avoid large database downloads.

### AI-Enhanced Analysis

LLM-based validation provides context-aware analysis of potential pathogen detections, reducing false positives and enhancing confidence in true detections.

### Batch Processing

The workflow uses a partition-based batch processing system for efficient handling of multiple samples, with custom I/O managers for CSV and FASTA data.

### Report Generation

Generates comprehensive PDF reports with pathogen insights, confidence scores, and recommendations using LaTeX templates.

## Advanced Configuration

For advanced configuration options, modify the following files:

- **resources/common_contaminants.py**: Configure contaminant detection options
- **resources/report_config.py**: Customize report generation options
- **resources/openai_client.py**: Configure OpenAI API parameters

## Integration

This package is designed to work with the output from the `czid_workflow` package, forming a complete metagenomic analysis pipeline.

## Notes

- For optimal performance with large datasets, consider adjusting batch sizes
- The lightweight mode for contaminant detection can be used to avoid large database downloads
- Custom report templates can be added to the `templates` directory
