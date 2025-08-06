# GHOST

GHOST (no acronym we just like the name) is a next-generation metagenomic sequencing pipeline designed to detect, classify, and report on pathogens in environmental and clinical samples.

## Overview

The pipeline contains 3 packages which are managed by the opensource data orchestration tool [Dagster](https://docs.dagster.io/). All packages can be executed independently or together. 

1. `czid_workflow`: performs a local execution of CZID's [short-read MNGS workflow](https://github.com/chanzuckerberg/czid-workflows/blob/main/workflows/short-read-mngs/README.md).
- input => paired-end Illumina sequencing FASTA/Q files
- output => taxon classifications, contigs, summary files.

2.  `mgs_analysis_workflow`: enriches output from czid_workflow and performs downstream analysis.
- input => all output files from czid_workflow
- output => pathogen identifications via Virus Host DB, LLM-enhanced pathogen detections, final user-friendly summary report.
           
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

The following environment variables (.env) control the pipeline's behavior:

### czid_workflow
- `FASTQ_INPUT_DIR`: Directory to monitor for new paired end Illumina FASTA files
- `FASTQ_OUTPUT_DIR`: Directory for output from czid workflow
- `CZID_WORKFLOWS_PATH`: Path to the czid-workflows repository clone (required for CZID integration)
- `MINIWDL_STORAGE_DIR`: Storage directory for miniwdl cache and intermediate files
- `MINIWDL_TIMEOUT`: Timeout in seconds for miniwdl execution (default: 3600)

### mgs_analysis_workflow
- `MGS_MONITORING_DIR`: Directory to monitor for new sequencing data
- `MGS_OUTPUT_DIR`: Directory for processed outputs and reports

### execution options
- Database configuration (if using PostgreSQL)
- `OPENAI_API_KEY`: Your OpenAI API key for LLM integration
- `LLM_TESTING_MODE`: Set to 'true' to limit to 10 API calls. 
- `SKIP_AI_DECISION`: Set to 'true' to skip LLM API 
- `SKIP_REPORT_GENERATION`: Set to 'true' to skip PDF report generation
- `SKIP_BLAST`: Set to 'true' to skip BLAST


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
   Navigate to the "Automation" tab and launch the czid_workflow or mgs_analysis_workflow via the sensors. When files are detected in the configured directories, they're automatically processed. 

## Pipeline Workflow

1. **Data Ingestion**: Monitors for new FASTQ data and ingests it into the pipeline
2. **CZID Processing**: Processes raw reads through the CZID metagenomic pipeline
3. **Taxonomic Classification**: Identifies and classifies potential pathogens
4. **Reference Matching**: Compares identified taxa with virus-host reference databases
5. **BLAST Analysis**: Performs BLAST searches on filtered contigs for confirmation
6. **AI-Enhanced Analysis**: Uses LLMs to validate and enrich detection results
7. **Report Generation**: Creates comprehensive reports with insights and recommendations

## Outputs

- **CSV Reports**: Detailed tabular data on all pathogen detections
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

## Documentation

- [Pathogen Classification Specification](docs/specifications/pathogen_classification_asset.md)
- [Custom Batch I/O Manager](docs/specifications/custom-batch-io-manager.md)
- [Virus-Host Database Specification](docs/specifications/reference_database/virus-host-db-specification.md)
