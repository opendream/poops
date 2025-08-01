import pandas as pd
from dagster import multi_asset, AssetOut, AssetExecutionContext
from .filtered_species_data import filtered_species_data
from .virus_host_database import virus_host_lookup
from ..partitions import batch_partitions


@multi_asset(
    outs={
        "known_pathogen_asset": AssetOut(
            description="Records where tax_id matches reference database entries",
            io_manager_key="batch_csv_io_manager"
        ),
        "unknown_pathogen_asset": AssetOut(
            description="Records where tax_id has no reference database matches",
            io_manager_key="batch_csv_io_manager"
        )
    },
    partitions_def=batch_partitions
)
def pathogen_classification_asset(
    context: AssetExecutionContext,
    filtered_species_data: pd.DataFrame,
    virus_host_lookup: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Pathogen classification that splits filtered species data into known and unknown pathogens.
    
    This multi-asset performs pathogen classification by cross-referencing taxonomic IDs 
    against the virus-host reference database and splits results into two datasets:
    - Known pathogens: Species with matches in the reference database
    - Unknown pathogens: Species with no reference database matches
    
    Args:
        context: Dagster asset execution context
        filtered_species_data: Filtered taxonomic species data
        virus_host_lookup: Virus-host reference lookup table
        
    Returns:
        Tuple of (known_pathogen_df, unknown_pathogen_df)
    """
    context.log.info(f"Starting pathogen classification for {len(filtered_species_data)} records")
    context.log.info(f"Reference database contains {len(virus_host_lookup)} virus entries")
    
    # Convert tax_id columns to string for consistent merging
    filtered_data = filtered_species_data.copy()
    lookup_data = virus_host_lookup.copy()
    
    # Ensure tax_id columns are strings
    filtered_data['tax_id'] = filtered_data['tax_id'].astype(str).str.strip()
    lookup_data['tax_id'] = lookup_data['tax_id'].astype(str).str.strip()
    
    # Debug: print unique tax_id samples from both DataFrames
    context.log.info(f"Sample tax_id from filtered_data: {filtered_data['tax_id'].unique()[:10]}")
    context.log.info(f"Sample tax_id from lookup_data: {lookup_data['tax_id'].unique()[:10]}")

    context.log.info("Performing left join between species data and reference database")
    
    # Left join to preserve all records from filtered_species_data
    merged_data = filtered_data.merge(
        lookup_data[['tax_id', 'host_ids', 'host_names', 'host_count']], 
        on='tax_id', 
        how='left'
    )

    # Debug: check how many rows matched
    context.log.info(f"Rows in filtered_data: {len(filtered_data)}")
    context.log.info(f"Rows in merged_data after join: {len(merged_data)}")
    context.log.info(f"Rows with host_ids not null: {merged_data['host_ids'].notna().sum()}")
    
    context.log.info(f"Merged dataset contains {len(merged_data)} records")
    
    # Split into known and unknown pathogens
    # Known pathogens: host_ids is not null (has reference database match) OR taxon classfier ALREADY labeled as known pathogen
    known_mask = merged_data['host_ids'].notna() | (merged_data['known_pathogen'] == 1)

    known_pathogens = merged_data[known_mask].copy()
    
    # Unknown pathogens: host_ids is null (no reference database match)
    # Return only original columns (exclude reference database columns)
    unknown_pathogens = merged_data[~known_mask][filtered_data.columns].copy()
    
    # Log classification results
    known_count = len(known_pathogens)
    unknown_count = len(unknown_pathogens)
    total_count = known_count + unknown_count
    
    context.log.info(f"classification results:")
    context.log.info(f"  Known pathogens: {known_count} ({known_count/total_count*100:.1f}%)")
    context.log.info(f"  Unknown pathogens: {unknown_count} ({unknown_count/total_count*100:.1f}%)")
    context.log.info(f"  Total classified: {total_count}")
    
    # Log some examples of known pathogens
    if not known_pathogens.empty:
        context.log.info("Sample known pathogens:")
        sample_known = known_pathogens[['tax_id', 'name', 'host_count']].head(3)
        for _, row in sample_known.iterrows():
            context.log.info(f"  {row['name']} (tax_id: {row['tax_id']}) -> {row['host_count']} hosts")
    
    # Log some examples of unknown pathogens
    if not unknown_pathogens.empty:
        context.log.info("Sample unknown pathogens:")
        sample_unknown = unknown_pathogens[['tax_id', 'name']].head(3)
        for _, row in sample_unknown.iterrows():
            context.log.info(f"  {row['name']} (tax_id: {row['tax_id']}) -> No host information")
    
    return known_pathogens, unknown_pathogens