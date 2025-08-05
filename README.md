# GHOST pipeline

## Overview

GHOST pipeline is a next-generation metagenomic sequencing pipeline designed to detect, classify, and report on pathogens in environmental and clinical samples. 

The pipeline contains 3 packages which are managed by the opensource data orchestration tool [Dagster](https://docs.dagster.io/). All packages can be executed independently or in tandem. 

1. `czid_workflow`: performs a local execution of CZID's [short-read MNGS workflow](https://github.com/chanzuckerberg/czid-workflows/blob/main/workflows/short-read-mngs/README.md).
   - input: paired-end Illumina sequencing FASTA/Q files
   - output: taxon classifications, contigs, summary files.

2.  `mgs_analysis_workflow`: enriches output from czid_workflow and performs downstream analysis.
   - input: all output files from czid_workflow
   - output: pathogen identifications via Virus Host DB, LLM-enhanced pathogen detections, final user-friendly summary report.
           
3.  `blast_api`: optional Node.js service for automated BLAST confirmation of ambiguous pathogen detections.

## Repository Structure

```
ghost_pipeline/
├── docs/                    # Documentation and specifications
│   └── specifications/      # Detailed specifications for components
├── ghost_pipeline/          # Main project code and configuration
│   ├── blast_api/           # Node.js BLAST API service
│   ├── czid_workflow/       # CZID integration package
│   │   ├── assets/          # Assets for FASTQ processing
│   │   ├── io_managers/     # I/O managers for FASTQ and workflow results
│   │   ├── jobs/            # FASTQ processing job definitions
│   │   ├── resources/       # CZID workflow resources
│   │   └── sensors/         # FASTQ run detection sensors
│   ├── mgs_analysis_workflow/    # Core Python package
│   │   ├── assets/          # Dagster assets for each processing step
│   │   ├── io_managers/     # Custom I/O managers for batch data
│   │   ├── jobs/            # Dagster job definitions
│   │   ├── prompts/         # LLM prompt templates
│   │   ├── resources/       # Resource definitions and shared utilities
│   │   ├── sensors/         # File system monitoring sensors
│   │   └── templates/       # Report templates
│   └── pyproject.toml       # Python package dependencies
```

## Requirements

### System Requirements
- **Python**: >=3.9, <3.13
- **Node.js**: Latest LTS version (for BLAST API service)
- **Docker**: Latest stable version (for containerized deployment)
- **MacTeX/XeLaTeX**: For PDF report generation
- **Pandoc**: For converting Markdown to PDF

### External Dependencies
- **OpenAI API**: Access required for LLM-enhanced analysis
- **PostgreSQL**: (Optional) For persistent storage of results

## Installation & Setup

1. **Clone the Repository**:
   ```bash
   git clone https://github.com/your-org/poops.git
   cd poops
   ```

2. **Install Python Dependencies**:
   ```bash
   cd ghost_pipeline
   poetry install
   ```

3. **Set Up Environment Variables**:
   ```bash
   cp .env.sample .env
   # Edit .env with your specific configuration
   ```

4. **Install Report Generation Tools**:
   ```bash
   # On macOS
   brew install pandoc
   brew install --cask mactex
   
   # On Linux
   sudo apt-get install pandoc texlive
   ```

5. **Start BLAST API Service** (Optional):
   ```bash
   cd ghost_pipeline/blast_api
   npm install
   docker-compose up -d
   ```

## Configuration

The following environment variables control the pipeline's behavior:

- `MGS_MONITORING_DIR`: Directory to monitor for new sequencing data
- `MGS_OUTPUT_DIR`: Directory for processed outputs and reports
- `OPENAI_API_KEY`: Your OpenAI API key for LLM integration
- `LLM_TESTING_MODE`: Set to 'true' to use mock LLM responses for testing
- `CZID_WORKFLOWS_PATH`: Path to the czid-workflows repository clone (required for CZID integration)
- `MINIWDL_STORAGE_DIR`: Storage directory for miniwdl cache and intermediate files
- `MINIWDL_TIMEOUT`: Timeout in seconds for miniwdl execution (default: 3600)
- Database configuration (if using PostgreSQL)

## Execution

### Using Dagster UI

1. **Start Dagster Web Server**:
   ```bash
   cd ghost_pipeline
   poetry run dagster dev
   ```

2. **Access the Dagster UI**:
   Open http://localhost:3000 in your browser

3. **Launch Jobs**:
   Navigate to the "Jobs" tab and launch the czid_workflow or mgs_analysis_workflow.

## Pipeline Workflow

1. **Data Ingestion**: Monitors for new FASTQ data and ingests it into the pipeline
2. **CZID Processing**: Processes raw reads through the CZID metagenomic pipeline
3. **Taxonomic Classification**: Identifies and classifies potential pathogens
4. **Contaminant Filtering**: Removes known laboratory and environmental contaminants
5. **BLAST Analysis**: Performs BLAST searches on filtered contigs for confirmation
6. **Confidence Assessment**: Evaluates detections with multi-level confidence scoring
7. **Reference Matching**: Compares identified taxa with virus-host reference databases
8. **AI-Enhanced Analysis**: Uses LLMs to validate and enrich detection results
9. **Report Generation**: Creates comprehensive reports with insights and recommendations

## Outputs

- **CSV Reports**: Detailed tabular data on all detections
- **Markdown Reports**: Human-readable analysis reports
- **PDF Reports**: Publication-ready reports for distribution
- **Metadata**: Execution metadata and performance metrics

## CZID Workflow Integration

The `czid_workflow` package provides direct integration with the Chan Zuckerberg ID (CZID) metagenomics pipeline, which uses Workflow Description Language (WDL) for execution.

### Prerequisites

1. **Clone the CZID Workflows Repository**:
   ```bash
   git clone https://github.com/chanzuckerberg/czid-workflows.git
   cd czid-workflows
   ```

2. **Setup the Environment**:
   ```bash
   # Create and activate a virtual environment
   python -m venv .venv
   source .venv/bin/activate
   
   # Install dependencies
   pip install -r requirements.txt
   
   # Install miniwdl
   pip install miniwdl
   ```

3. **Set Required Environment Variables**:
   ```bash
   export CZID_WORKFLOWS_PATH=/path/to/czid-workflows
   export MINIWDL_STORAGE_DIR=/path/to/storage/directory
   ```

### Running CZID Workflows

The pipeline integrates CZID workflows in the following ways:

1. **Automatic FASTQ Detection**:
   - The `fastq_run_detector` sensor monitors a specified directory for new FASTQ files
   - When paired-end FASTQ files are detected, they're automatically processed

2. **Manual Processing**:
   ```bash
   cd ghost_pipeline
   poetry run dagster job execute fastq_processing_job -c '{"ops": {"czid_workflow_results": {"config": {"run_id": "your_run_id"}}}}'
   ```

3. **WDL Execution Steps**:
   The short-read-mngs workflow performs these steps:
   - **Host Filtering**: Removes host DNA sequences
   - **Non-Host Alignment**: Aligns remaining reads against reference databases
   - **Post-Processing**: Performs taxonomic assignment and abundance estimation
   - **Reporting**: Generates summary statistics and visualizations

4. **Workflow Configuration**:
   - The default configuration is set to process all reads without subsampling
   - Output includes full taxonomic classification and statistical analysis

5. **Accessing Results**:
   - Processed results are available through the `processed_results` asset
   - These are automatically integrated with the downstream GHOST pipeline
   
For more detailed information on the CZID workflows, refer to the [CZID Workflows Documentation](https://github.com/chanzuckerberg/czid-workflows/blob/main/workflows/short-read-mngs/README.md).

## Documentation

- [Pathogen Classification Specification](docs/specifications/pathogen_classification_asset.md)
- [Custom Batch I/O Manager](docs/specifications/custom-batch-io-manager.md)
- [Virus-Host Database Specification](docs/specifications/reference_database/virus-host-db-specification.md)
