import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from .pathogen_classification import pathogen_classification_asset


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    description="Filters unknown pathogen data based on read count and RPM thresholds",
)
def filtered_unknown_pathogen_asset(
    context: AssetExecutionContext, unknown_pathogen_asset: pd.DataFrame
) -> pd.DataFrame:
    """
    Filters unknown pathogen data based on specified thresholds.
    
    Applies filtering criteria to unknown pathogens:
    - High nt_count > 50 OR
    - nt_rpm > 10
    
    Args:
        context: Dagster asset execution context
        unknown_pathogen_asset: Unknown pathogens from the pathogen classifier
        
    Returns:
        DataFrame with filtered unknown pathogen data meeting threshold criteria
    """
    context.log.info(f"Processing {len(unknown_pathogen_asset)} unknown pathogen records")
    
    if unknown_pathogen_asset.empty:
        context.log.warning("No unknown pathogen data to filter")
        return pd.DataFrame()
    
    # Apply filtering criteria: (nt_count > 50 OR nt_rpm > 10) OR (nr_count > 50 OR nr_rpm > 10)
    filter_mask = (
        (unknown_pathogen_asset["nt_count"] > 50) |
        (unknown_pathogen_asset["nt_rpm"] > 10) |
        (unknown_pathogen_asset["nr_count"] > 50) |
        (unknown_pathogen_asset["nr_rpm"] > 10)
    )
    
    filtered_data = unknown_pathogen_asset[filter_mask].copy()
    
    # Log filtering statistics
    total_records = len(unknown_pathogen_asset)
    filtered_records = len(filtered_data)
    filter_rate = (filtered_records / total_records * 100) if total_records > 0 else 0
    
    context.log.info(f"Filtering results:")
    context.log.info(f"  Total unknown pathogens: {total_records}")
    context.log.info(f"  Records meeting criteria: {filtered_records} ({filter_rate:.1f}%)")
    context.log.info(f"  Filtered out: {total_records - filtered_records} ({100 - filter_rate:.1f}%)")
    
    # Log breakdown by criteria
    if not unknown_pathogen_asset.empty:
        nt_count_mask = unknown_pathogen_asset["nt_count"] > 50
        nt_rpm_mask = unknown_pathogen_asset["nt_rpm"] > 10
        nr_count_mask = unknown_pathogen_asset["nr_count"] > 50
        nr_rpm_mask = unknown_pathogen_asset["nr_rpm"] > 10
        
        context.log.info("Filtering criteria breakdown:")
        context.log.info(f"  nt_count > 50: {nt_count_mask.sum()} records")
        context.log.info(f"  nt_rpm > 10: {nt_rpm_mask.sum()} records")
        context.log.info(f"  nr_count > 50: {nr_count_mask.sum()} records")
        context.log.info(f"  nr_rpm > 10: {nr_rpm_mask.sum()} records")
    
    # Log sample of filtered data
    if not filtered_data.empty:
        context.log.info("Sample filtered unknown pathogens:")
        sample_data = filtered_data[['tax_id', 'name', 'nt_count', 'nt_rpm', 'nr_count', 'nr_rpm']].head(5)
        for _, row in sample_data.iterrows():
            context.log.info(f"  {row['name']} (tax_id: {row['tax_id']}) -> NT: count={row['nt_count']}, rpm={row['nt_rpm']:.2f} | NR: count={row['nr_count']}, rpm={row['nr_rpm']:.2f}")
    
    return filtered_data