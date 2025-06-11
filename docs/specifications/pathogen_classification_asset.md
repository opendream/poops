# Pathogen Classifier Multi-Asset Specification

## Overview

The Pathogen Classifier Multi-Asset performs pathogen classification by cross-referencing taxonomic IDs against the reference database and splits results into known and unknown pathogen datasets.

## Asset Configuration

**Type**: `multi_asset` with named outputs  
**Outputs**:

- `known_pathogen_asset` → pd.DataFrame
- `unknown_pathogen_asset` → pd.DataFrame

## Input Dependencies

- `filtered_species_data` → pd.DataFrame (from poops_middleware/assets/filtered_species_data.py)
- `reference_database_asset` → pd.DataFrame (from #3)

## Output Schemas

### Known Pathogen Asset

**Description**: Records where `tax_id` matches reference database entries  
**Schema**:

- `tax_id`: Taxonomic identifier
- `tax_level`: Taxonomic classification level
- `species_name`: Species identification
- `tax_classification`: Full taxonomic hierarchy
- `nt_count`: Nucleotide sequence count
- `nr_count`: Non-redundant sequence count
- `config_count`: Configuration-specific count
- `host_ids`: List of host taxonomic IDs
- `host_names`: List of host names

### Unknown Pathogen Asset

**Description**: Records where `tax_id` has no reference database matches  
**Schema**: Identical to input `filtered_species_data` (no additional fields)

- `tax_id`, `tax_level`, `species_name`, `tax_classification`, `nt_count`, `nr_count`, `config_count`

## Implementation Requirements

### Data Processing Logic

1. **Classification Merge**

   - Left join input data with pathogen lookup results on `tax_id`
   - Preserve all original records from `filtered_species_data`

2. **Dataset Splitting**

   - **Known Pathogens**: Records where `host_ids` is not null
   - **Unknown Pathogens**: Records where `host_ids` is null

3. **Schema Enforcement**
   - Known pathogens: Include all classification columns
   - Unknown pathogens: Return only original `filtered_species_data` columns

### Code Template

```python
from dagster import multi_asset, AssetOut
import sqlite3
import pandas as pd

@multi_asset(
    outs={
        "known_pathogen_asset": AssetOut(
            description="Records where tax_id matches reference database entries"
        ),
        "unknown_pathogen_asset": AssetOut(
            description="Records where tax_id has no reference database matches"
        )
    }
)
def pathogen_classifier_asset(
    filtered_species_data: pd.DataFrame,
    reference_database_asset: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:


    # Data merging and splitting
    # [Implement classification logic]

    # Return tuple: (known_pathogen_df, unknown_pathogen_df)
    return known_pathogens, unknown_pathogens
```

## Usage Example

```python
# Downstream assets can directly reference the named outputs
@asset
def pathogen_analysis_asset(
    known_pathogen_asset: pd.DataFrame
) -> pd.DataFrame:
    # Analyze known pathogens
    return analysis_results

@asset
def novel_species_asset(
    unknown_pathogen_asset: pd.DataFrame
) -> pd.DataFrame:
    # Process unknown taxa
    return novel_candidates
```
