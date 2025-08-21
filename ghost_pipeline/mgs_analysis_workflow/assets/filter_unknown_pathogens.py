import os
import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from ..resources.common_contaminants import (
    is_known_contaminant, 
    filter_contaminants_from_dataframe,
    get_contaminants_from_dataframe
)
from .pathogen_classification import pathogen_classification_asset

# Feature flags for testing
SKIP_BLAST = os.getenv("SKIP_BLAST", "false").lower() == "true"


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    description="Filters unknown pathogen data based on read count, RPM thresholds, and removes known contaminants",
)
def filter_unknown_pathogens(
    context: AssetExecutionContext, unknown_pathogen_asset: pd.DataFrame
) -> pd.DataFrame:
    """
    Filters unknown pathogen data based on specified thresholds and removes known contaminants.
    
    Applies filtering criteria to unknown pathogens:
    (
        - nt_count > 50 OR
        - nt_rpm > 10 OR
        - nr_count > 50 OR
        - nr_rpm > 10
    )
    AND
    (
        - nt_contigs > 1 OR
        - nr_contigs > 1
    )
    
    Then removes any known laboratory contaminants or common phages.
    
    Args:
        context: Dagster asset execution context
        unknown_pathogen_asset: Unknown pathogens from the pathogen classifier
        
    Returns:
        DataFrame with filtered unknown pathogen data meeting threshold criteria
        and not matching known contaminants
    """
    context.log.info(f"Processing {len(unknown_pathogen_asset)} unknown pathogen records")
    
    if unknown_pathogen_asset.empty:
        context.log.warning("No unknown pathogen data to filter")
        return pd.DataFrame()
    
    # Apply filtering criteria: 
    # (nt_count > 50 OR nt_rpm > 10 OR nr_count > 50 OR nr_rpm > 10) AND (nt_contigs > 1 OR nr_contigs > 1)
    count_rpm_mask = (
        (unknown_pathogen_asset["nt_count"] > 50) |
        (unknown_pathogen_asset["nt_rpm"] > 10) |
        (unknown_pathogen_asset["nr_count"] > 50) |
        (unknown_pathogen_asset["nr_rpm"] > 10)
    )
    
    contig_mask = (
        (unknown_pathogen_asset["nt_contigs"] > 1) |
        (unknown_pathogen_asset["nr_contigs"] > 1)
    )
    
    filter_mask = count_rpm_mask & contig_mask
    
    # Apply initial threshold filtering
    filtered_data = unknown_pathogen_asset[filter_mask].copy()
    
    # Log filtering statistics for thresholds
    total_records = len(unknown_pathogen_asset)
    threshold_filtered_records = len(filtered_data)
    threshold_filter_rate = (threshold_filtered_records / total_records * 100) if total_records > 0 else 0
    
    context.log.info(f"Threshold filtering results:")
    context.log.info(f"  Total unknown pathogens: {total_records}")
    context.log.info(f"  Records meeting threshold criteria: {threshold_filtered_records} ({threshold_filter_rate:.1f}%)")
    
        # Filter out known contaminants and phages using the improved taxid-based filter
    if not filtered_data.empty:
        # Get identified contaminants before filtering - pass context for proper logging
        contaminants_data = get_contaminants_from_dataframe(
            filtered_data, taxid_col='tax_id', name_col='name', context=context
        )
        
        # Count contaminants being removed
        contaminants_removed = contaminants_data[contaminants_data['is_contaminant']].copy()
        contaminant_count = len(contaminants_removed)
        
        # Log the contaminants being removed for inspection
        if contaminant_count > 0:
            # Use debug level for detailed contaminant information
            context.log.debug("Contaminants being removed:")
            for _, row in contaminants_removed.iterrows():
                context.log.debug(f"  Removing: tax_id={row['tax_id']}, name={row['name']}")
        
        # Apply the filter to remove contaminants - pass context for proper logging
        filtered_data = filter_contaminants_from_dataframe(
            filtered_data, taxid_col='tax_id', name_col='name', context=context
        )
        
        # Log contaminant filtering statistics
        contaminant_filter_rate = (contaminant_count / threshold_filtered_records * 100) if threshold_filtered_records > 0 else 0
        context.log.info(f"Contaminant filtering results:")
        context.log.info(f"  Contaminants removed: {contaminant_count} ({contaminant_filter_rate:.1f}%)")
        
        if contaminant_count > 0:
            context.log.info("Sample removed contaminants:")
            sample_contaminants = contaminants_removed[['tax_id', 'name']].head(5)
            for _, row in sample_contaminants.iterrows():
                context.log.info(f"  {row['name']} (tax_id: {row['tax_id']}")
    
    # Calculate final filtering statistics
    final_filtered_records = len(filtered_data)
    final_filter_rate = (final_filtered_records / total_records * 100) if total_records > 0 else 0
    
    context.log.info(f"Final filtering results:")
    context.log.info(f"  Records retained: {final_filtered_records} ({final_filter_rate:.1f}%)")
    context.log.info(f"  Total filtered out: {total_records - final_filtered_records} ({100 - final_filter_rate:.1f}%)")
    
    # Log breakdown by criteria
    if not unknown_pathogen_asset.empty:
        nt_count_mask = unknown_pathogen_asset["nt_count"] > 50
        nt_rpm_mask = unknown_pathogen_asset["nt_rpm"] > 10
        nr_count_mask = unknown_pathogen_asset["nr_count"] > 50
        nr_rpm_mask = unknown_pathogen_asset["nr_rpm"] > 10
        nt_contigs_mask = unknown_pathogen_asset["nt_contigs"] > 1
        nr_contigs_mask = unknown_pathogen_asset["nr_contigs"] > 1
        
        context.log.info("Filtering criteria breakdown:")
        context.log.info(f"  nt_count > 50: {nt_count_mask.sum()} records")
        context.log.info(f"  nt_rpm > 10: {nt_rpm_mask.sum()} records")
        context.log.info(f"  nr_count > 50: {nr_count_mask.sum()} records")
        context.log.info(f"  nr_rpm > 10: {nr_rpm_mask.sum()} records")
        context.log.info(f"  nt_contigs > 1: {nt_contigs_mask.sum()} records")
        context.log.info(f"  nr_contigs > 1: {nr_contigs_mask.sum()} records")
        context.log.info(f"  Count/RPM criteria met: {count_rpm_mask.sum()} records")
        context.log.info(f"  Contig criteria met: {contig_mask.sum()} records")
        context.log.info(f"  All threshold criteria met: {filter_mask.sum()} records")
    
    # Log sample of final filtered data
    if not filtered_data.empty:
        context.log.info("Sample filtered unknown pathogens (after all filtering):")
        sample_data = filtered_data[['tax_id', 'name', 'nt_count', 'nt_rpm', 'nt_contigs', 'nr_count', 'nr_rpm', 'nr_contigs']].head(5)
        for _, row in sample_data.iterrows():
            context.log.info(
                f"  {row['name']} (tax_id: {row['tax_id']}) -> "
                f"NT: count={row['nt_count']}, rpm={row['nt_rpm']:.2f}, contigs={row['nt_contigs']} | "
                f"NR: count={row['nr_count']}, rpm={row['nr_rpm']:.2f}, contigs={row['nr_contigs']}"
            )
    
    return filtered_data