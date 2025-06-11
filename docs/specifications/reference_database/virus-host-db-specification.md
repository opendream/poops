# Virus-Host Database Integration Specification

## Overview

This specification outlines the integration of the Virus-Host Database (virushostdb) into the POOPS middleware pipeline. The database provides comprehensive virus-host associations that will be used to enhance taxonomic analysis.

## Data Source

- **URL**: https://www.genome.jp/ftp/db/virushostdb/virushostdb.tsv
- **Format**: Tab-separated values (TSV)
- **Size**: ~14.5 MB
- **Update Frequency**: To be determined

## Data Schema

### Virus-Host Database Columns

1. `virus tax id` - NCBI taxonomy ID for the virus
2. `virus name` - Scientific name of the virus
3. `virus lineage` - Full taxonomic lineage of the virus
4. `refseq id` - Reference sequence identifiers (comma-separated if multiple)
5. `KEGG GENOME` - KEGG genome database identifier
6. `KEGG DISEASE` - KEGG disease database identifier
7. `DISEASE` - Associated disease information
8. `host tax id` - NCBI taxonomy ID for the host organism
9. `host name` - Scientific name of the host
10. `host lineage` - Full taxonomic lineage of the host
11. `pmid` - PubMed IDs for references
12. `evidence` - Type of evidence (e.g., Literature, RefSeq, NCBI Virus)
13. `sample type` - Type of sample
14. `source organism` - Source organism information

## Asset Pipeline Design

### 1. `virus_host_raw_data` Asset

**Purpose**: Download and load the virus-host database

- **Input**: Download from virushostdb URL
- **Output**: Raw DataFrame with all columns
- **Partitioning**: Not partitioned (reference database)
- **Update Strategy**: Daily/weekly check for updates (configurable)

### 2. `virus_host_processed_data` Asset

**Purpose**: Clean and filter the virus-host data for relevant columns

- **Input**: `virus_host_raw_data`
- **Output**: Filtered DataFrame with selected columns:
  - `virus_tax_id`
  - `virus_name`
  - `virus_lineage`
  - `host_tax_id`
  - `host_name`
  - `host_lineage`
  - `refseq_id`
  - `evidence`
- **Processing**:
  - Remove empty/null tax IDs
  - Handle multiple RefSeq IDs (split comma-separated values)
  - Standardize lineage format

### 3. Filtering for target species

**Purpose**: Filter the processed data for specific target species

- **Input**: `virus_host_processed_data`
- **Output**: DataFrame filtered for target species

- **Processing**:
  - Filter based on a predefined list of target species (e.g., human, pig, chicken, etc

```python
target_species = {
    '9606': 'Homo sapiens',
    '9823': 'Sus scrofa',
    '9031': 'Gallus gallus'
}

# Filter logic:
filtered_data = raw_data[
    (raw_data['host_tax_id'].isin(['9606', '9823', '9031'])) |
    (raw_data['host_name'].isin(['Homo sapiens', 'Sus scrofa', 'Gallus gallus']))
]
```

### 4. Transform into Host-Aggregated Format

**Purpose**: Consolidate multiple host into one `host_tax_ids` and `host_names`, `host_count` columns.

- **Input**: `virus_host_filtered_data`
- **Output**: DataFrame with aggregated host information
- **Processing**:
  - Group by `virus_tax_id` and aggregate host information
  - Create lists for `host_tax_ids` and `host_names`
  - Count unique hosts for `host_count`
