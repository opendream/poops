# CZID Workflow Package

## Overview

The `czid_workflow` package is a core component of the GHOST pipeline that provides direct integration with the Chan Zuckerberg ID (CZID) metagenomics pipeline. This package handles the processing of raw FASTQ sequencing data through a series of bioinformatics workflows, resulting in taxonomic classification of reads and contigs.

## Key Features

- **Automated FASTQ Processing**: Monitors directories for new paired-end FASTQ files and automatically processes them
- **Workflow Execution**: Runs CZID's short-read MNGS workflow using miniwdl as the execution engine
- **Partitioned Processing**: Uses run-based partitioning to process multiple sequencing runs independently
- **Standardized Outputs**: Generates consistent taxonomic classification results, contig files, and summary statistics

## Directory Structure

```
czid_workflow/
├── assets/                # Dagster assets for processing FASTQ data
│   ├── __init__.py
│   ├── czid_workflow_execution.py  # Executes the CZID workflow using miniwdl
│   ├── fastq_input_asset.py        # Identifies and validates input FASTQ files
│   └── processed_results.py        # Processes and standardizes workflow outputs
├── definitions.py         # Dagster component definitions (assets, jobs, sensors, resources)
├── io_managers/           # Custom I/O managers for handling FASTQ and workflow data
│   ├── __init__.py
│   ├── batch_fastq_io_manager.py   # Manages batched FASTQ files
│   ├── fastq_input_io_manager.py   # Handles input FASTQ files
│   ├── miniwdl_results_io_manager.py  # Manages WDL workflow outputs
│   └── processed_results_io_manager.py  # Handles processed result files
├── jobs/                  # Dagster job definitions
│   ├── __init__.py
│   └── fastq_processing_job.py     # Defines the main FASTQ processing job
├── partitions.py          # Defines partitioning strategy for FASTQ runs
├── resources/             # Resource definitions for the workflow
│   ├── __init__.py
│   ├── czid_workflows_resource.py  # Configuration for CZID workflow execution
│   ├── fastq_data_location.py      # Input directory configuration
│   ├── fastq_output_location.py    # Output directory configuration
│   └── README.md                   # Resource documentation
└── sensors/               # Sensors for detecting new data
    ├── __init__.py
    └── fastq_run_detector.py       # Detects new FASTQ runs for processing
```

## Workflow Process

1. **Data Detection**: The `fastq_run_detector` sensor monitors the configured input directory for new paired-end FASTQ files
2. **Data Validation**: The `fastq_input_files` asset validates and prepares the FASTQ files for processing
3. **Workflow Execution**: The `czid_workflow_execution` asset runs the CZID short-read MNGS workflow using miniwdl
4. **Result Processing**: The `processed_results` asset standardizes and organizes the workflow outputs for downstream analysis

## Configuration

The package requires the following environment variables:

- `FASTQ_INPUT_DIR`: Directory to monitor for new paired-end FASTQ files
- `FASTQ_OUTPUT_DIR`: Directory for storing CZID workflow outputs
- `MINIWDL_STORAGE_DIR`: Storage directory for miniwdl cache and intermediate files

## Usage

1. **Setup Environment Variables**:
   ```bash
   export FASTQ_INPUT_DIR=/path/to/fastq/input
   export FASTQ_OUTPUT_DIR=/path/to/fastq/output
   export MINIWDL_STORAGE_DIR=/path/to/miniwdl/storage
   ```

2. **Run with Dagster**:
   ```bash
   dagster dev -m ghost_pipeline.czid_workflow
   ```

3. **Manual Execution**:
   You can also trigger the job manually through the Dagster UI by navigating to the "Jobs" tab and launching the `fastq_processing_job`.

## Output Structure

The workflow generates the following outputs in the `FASTQ_OUTPUT_DIR`:

- **Taxonomic Classifications**: NCBI taxonomic assignments for each read
- **Contig Files**: Assembled contigs in FASTA format
- **Summary Files**: CSV files with read counts, taxonomic summaries, and quality metrics
- **Log Files**: Processing logs and diagnostic information

## Dependencies

- **miniwdl**: For executing the CZID workflow
- **pandas**: For data processing and manipulation
- **dagster**: For workflow orchestration
- **CZID Workflows**: The CZID short-read MNGS workflow (must be installed separately)

## Integration

This package is designed to work seamlessly with the `mgs_analysis_workflow` package, which performs downstream analysis of the CZID workflow outputs.

## Notes

- The package assumes paired-end sequencing data (R1 and R2 files)
- File naming conventions should follow standard Illumina formats for automatic detection
- For large datasets, adjust resource allocation in the `czid_workflows_resource.py` file
