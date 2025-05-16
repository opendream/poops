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
