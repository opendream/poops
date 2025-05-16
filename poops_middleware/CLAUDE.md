# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Poops Middleware is a data processing pipeline built using Dagster for workflow orchestration.

## Environment Setup

```bash
# Install dependencies
poetry install

# Start the Dagster UI
poetry run dagster dev
```

## Repository Structure

The codebase is organized as follows:

```
poops_middleware/
├── __init__.py              # Package initialization
├── assets/                  # Dagster assets (data artifacts)
│   ├── __init__.py
│   └── filtered_taxonomic_data.py
├── definitions.py           # Dagster definitions configuration
├── taxonomic_data_jobs.py   # Dagster job definitions
├── ops/                     # Dagster operations (processing steps)
│   ├── __init__.py
│   └── taxonomic_data_integration.py
├── resources/               # Shared resources and configurations
│   ├── __init__.py
│   └── taxonomic_data_location.py
└── sensors/                 # Monitoring components that trigger workflows
    ├── __init__.py
    └── taxonomic_sampling_detector.py
```

## Development Guidelines

1. Use Poetry for dependency management
2. Use Dagster for workflow orchestration
3. The project follows a standard Dagster structure with:
   - Assets for data artifacts
   - Operations for processing steps
   - Resources for shared functionality
   - Sensors for triggering workflows
   - Jobs for defining workflow pipelines