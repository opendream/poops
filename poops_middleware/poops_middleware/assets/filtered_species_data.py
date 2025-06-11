import pandas as pd
from dagster import asset

from ..partitions import batch_partitions
from .merged_taxonomic_data import merged_taxonomic_data
from .sequencing_summary_metrics import sequencing_summary_metrics


@asset(partitions_def=batch_partitions, io_manager_key="batch_csv_io_manager")
def filtered_species_data(context, merged_taxonomic_data, sequencing_summary_metrics):
    """
    Filter merged taxonomic data for species-level results with quality and metadata criteria.
    Incorporates sequencing QC metrics to filter out low quality samples.
    """
    
    # Check if sequencing metrics are available
    if sequencing_summary_metrics.empty:
        context.log.warning("No sequencing metrics available, falling back to original filtering")
        
        # Fallback to original filtering if metrics are not available
        species_data = merged_taxonomic_data[
            (merged_taxonomic_data["tax_level"] == 1)
            & (
                (merged_taxonomic_data["nt_rpm"] >= 1)
                | (merged_taxonomic_data["nr_rpm"] >= 1)
                | (merged_taxonomic_data["nt_count"] >= 3)
            )
            & (merged_taxonomic_data["nt_alignment_length"] > 50)
            & (merged_taxonomic_data["is_phage"] == False)
            & (~merged_taxonomic_data["base_sample"].isna())
        ]
    else:
        # Merge taxonomic data with QC metrics
        merged_with_qc = pd.merge(
            merged_taxonomic_data,
            sequencing_summary_metrics[['sample_name_clean', 'total_reads', 'water_control']],
            left_on='sample_name',
            right_on='sample_name_clean',
            how='left'
        )
        
        # Apply enhanced filtering with QC metrics
        species_data = merged_with_qc[
            # Quality control filters
            (merged_with_qc['total_reads'] >= 1_000_000)
            & (merged_with_qc['water_control'] != 'Yes')
            # Updated taxonomic filters
            & (merged_with_qc['category'] == 'viruses')
            & (merged_with_qc['is_phage'] == False)
            & (merged_with_qc['tax_level'] == 1)
            # Keep existing metadata filter
            & (~merged_with_qc['base_sample'].isna())
        ]
        
        # Drop the temporary columns
        species_data = species_data.drop(columns=['sample_name_clean'])
        
        context.log.info(f"Filtered {len(species_data)} records from {len(merged_taxonomic_data)} after applying QC filters")
    
    return species_data
