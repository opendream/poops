# Resources for CZID Workflow

This directory contains resource files and helper modules for the CZID Workflow package.

## Contents

- `pathogen_list.py`: Module for fetching and caching the official CZ ID pathogen list
  - Fetches pathogen list from czid.org/pathogen_list.json
  - Caches the list locally to reduce API calls
  - Provides fallback options if the remote source is unavailable

## Usage

```python
from czid_workflow.resources.pathogen_list import fetch_pathogen_list

# Get the current list of known pathogens (from cache if available)
known_pathogens = fetch_pathogen_list()

# Force a refresh from the remote source
known_pathogens = fetch_pathogen_list(force_refresh=True)

# Check if a taxon is a known pathogen
tax_id = 573  # Klebsiella pneumoniae
is_pathogen = tax_id in known_pathogens
```

## Local Cache

The pathogen list is cached in `pathogen_list_cache.json` with a default expiration of 24 hours.
