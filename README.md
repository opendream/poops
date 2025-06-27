# POOPS: Pathogen Outbreak Observation Processing System

## Overview

POOPS (Pathogen Outbreak Observation Processing System) is a next-generation metagenomic sequencing pipeline designed to detect, classify, and report on pathogens in environmental and clinical samples. This system uses a combination of bioinformatics tools, machine learning algorithms, and large language models (LLMs) to provide comprehensive pathogen detection and analysis reports.

The pipeline processes raw metagenomic data, identifies potential pathogens, validates their presence through robust confidence scoring, and generates detailed reports with insights and recommendations for further action.

## Features

- **Taxonomic Classification**: Analysis and classification of genomic sequences to identify pathogens
- **Reference Database Integration**: Uses NCBI nr/nt databases and custom virus-host databases
- **Multiple Confidence Levels**: True Positive, Moderate, False Positive, and Ambiguous detection classifications
- **Machine Learning Enhancement**: LLM-driven analysis for improved detection and insights
- **Comprehensive Reporting**: Generates detailed PDF/Markdown reports with expert analysis and recommendations
- **Batch Processing**: Process multiple samples in batches with partition-based workflows
- **Robust Data Management**: Structured I/O management for CSV and FASTA data
- **Customizable Execution**: Environment variables for flexible deployment configurations
- **Web Service Integration**: BLAST API service for extended sequence analysis capabilities

## Repository Structure

```
poops/
├── docs/                    # Documentation and specifications
│   ├── dagster-101.md       # Dagster introduction for users
│   └── specifications/      # Detailed specifications for components
├── poops_middleware/        # Main project code and configuration
│   ├── blast_api/           # Node.js BLAST API service
│   ├── poops_middleware/    # Core Python package
│   │   ├── assets/          # Dagster assets for each processing step
│   │   ├── io_managers/     # Custom I/O managers for batch data
│   │   ├── jobs/            # Dagster job definitions
│   │   ├── prompts/         # LLM prompt templates
│   │   ├── resources/       # Resource definitions
│   │   ├── sensors/         # File system monitoring sensors
│   │   └── templates/       # Report templates
│   ├── sampling_data/       # Sample data directory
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
   cd poops_middleware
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
   cd poops_middleware/blast_api
   npm install
   docker-compose up -d
   ```

## Configuration

The following environment variables control the pipeline's behavior:

- `SAMPLING_MONITORING_DIR`: Directory to monitor for new sequencing data
- `SAMPLING_OUTPUT_DIR`: Directory for processed outputs and reports
- `OPENAI_API_KEY`: Your OpenAI API key for LLM integration
- `LLM_TESTING_MODE`: Set to 'true' to use mock LLM responses for testing
- Database configuration (if using PostgreSQL)

## Execution

### Using Dagster UI

1. **Start Dagster Web Server**:
   ```bash
   cd poops_middleware
   poetry run dagster dev
   ```

2. **Access the Dagster UI**:
   Open http://localhost:3000 in your browser

3. **Launch Jobs**:
   Navigate to the "Jobs" tab and launch the taxonomic_data_integration_job or other available jobs.

## Pipeline Workflow

1. **Data Ingestion**: Monitors for new sequencing data and ingests it into the pipeline
2. **Taxonomic Classification**: Processes sequences to identify potential pathogens
3. **Reference Matching**: Compares identified taxa with reference databases
4. **Confidence Assessment**: Evaluates detections with confidence scoring
5. **AI-Enhanced Analysis**: Uses LLMs to validate and enrich detection results
6. **Report Generation**: Creates comprehensive reports with insights and recommendations

## Outputs

- **CSV Reports**: Detailed tabular data on all detections
- **Markdown Reports**: Human-readable analysis reports
- **PDF Reports**: Publication-ready reports for distribution
- **Metadata**: Execution metadata and performance metrics

## Documentation

For more detailed information, refer to the documentation:

- [Dagster 101: Introduction for poops_middleware Users](docs/dagster-101.md)
- [Pathogen Classification Specification](docs/specifications/pathogen_classification_asset.md)
- [Custom Batch I/O Manager](docs/specifications/custom-batch-io-manager.md)
- [Virus-Host Database Specification](docs/specifications/reference_database/virus-host-db-specification.md)
