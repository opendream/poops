import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from ..resources.common_contaminants import is_known_contaminant
from .contig_blast_executor import contig_blast_executor


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    description="Filter and process BLAST results CSV with confidence thresholds",
)
def contig_blast_results_filter(
    context: AssetExecutionContext,
    contig_blast_executor: pd.DataFrame,
) -> pd.DataFrame:
    """
    Filter and process BLAST results CSV with confidence thresholds.

    This asset:
    1. Applies confidence thresholds (High: ≥85% identity, Medium: ≥75% identity)
    2. Filters by alignment length and query coverage
    3. Assigns confidence levels based on thresholds
    4. Removes redundant matches (keeps best per contig)

    Args:
        context: Dagster asset execution context
        contig_blast_executor: DataFrame with BLAST results

    Returns:
        DataFrame with filtered high-confidence BLAST matches
    """

    if contig_blast_executor.empty:
        context.log.warning("No BLAST results to filter")
        return pd.DataFrame()

    initial_count = len(contig_blast_executor)
    context.log.info(f"Starting with {initial_count} BLAST results")

    # Apply new taxid change and specificity filtering logic
    filtered_df = filter_by_taxid_changes_and_specificity(contig_blast_executor, context)

    # Filter out phage sequences
    filtered_df = filter_phages(filtered_df, context)
    
    # Filter for species-level results only
    filtered_df = filter_species_level_only(filtered_df, context)

    # Apply basic quality filters
    filtered_df = apply_quality_filters(filtered_df, context)
    
    # Filter out known contaminants
    filtered_df = filter_known_contaminants(filtered_df, context)

    # Assign confidence levels
    filtered_df = assign_confidence_levels(filtered_df, context)

    # Remove redundant matches (keep best per contig)
    filtered_df = remove_redundant_matches(filtered_df, context)

    # Sort by confidence and bit score
    filtered_df = filtered_df.sort_values([
        'confidence_level_rank', 'bit_score', 'identity_percent'
    ], ascending=[True, False, False])

    final_count = len(filtered_df)
    context.log.info(f"Filtered to {final_count} high-quality results ({final_count/initial_count*100:.1f}% retained)")

    # Log confidence level distribution
    confidence_counts = filtered_df['confidence_level'].value_counts()
    context.log.info(f"Confidence level distribution: {confidence_counts.to_dict()}")

    return filtered_df


def filter_by_taxid_changes_and_specificity(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Filter BLAST results based on taxid changes and specificity improvements.
    
    Keeps rows where:
    1. BLAST tax_id CHANGED from original_tax_id AND the new taxid is more specific (species > genus)
    
    Removes rows where:
    2. BLAST tax_id is the SAME as original_tax_id
    
    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context

    Returns:
        DataFrame with filtered results based on taxid logic
    """
    initial_count = len(df)

    # Convert both tax_id columns to string for comparison
    df = df.copy()
    df['tax_id_str'] = df['tax_id'].astype(str)
    df['original_tax_id_str'] = df['original_tax_id'].astype(str)
    
    # First, remove rows where tax_id matches original_tax_id (requirement 2)
    same_taxid_mask = df['tax_id_str'] == df['original_tax_id_str']
    removed_same_count = same_taxid_mask.sum()
    
    # Keep only rows where taxid changed
    changed_df = df[~same_taxid_mask].copy()
    
    context.log.info(f"Removed {removed_same_count} rows where BLAST tax_id equals original_tax_id")
    
    if removed_same_count > 0:
        # Log some examples of removed self-matches
        removed_examples = df[same_taxid_mask].head(3)
        for _, row in removed_examples.iterrows():
            context.log.info(f"  Removed self-match: {row['contig_name']} (tax_id: {row['tax_id']})")
    
    # Now check for specificity improvements (requirement 1)
    # We need to check if the new taxid is more specific (species level vs genus level)
    # This requires looking at the taxonomic rank information
    
    # Check if we have rank information in the dataframe
    if 'tax_rank' in changed_df.columns and 'original_tax_rank' in changed_df.columns:
        # Define rank hierarchy (lower number = more specific)
        rank_hierarchy = {
            'species': 1,
            'subspecies': 0,
            'genus': 2,
            'family': 3,
            'order': 4,
            'class': 5,
            'phylum': 6,
            'kingdom': 7,
            'superkingdom': 8
        }
        
        def get_rank_value(rank):
            """Get numeric value for rank, lower is more specific."""
            if pd.isna(rank) or rank == '':
                return 999  # Unknown rank
            return rank_hierarchy.get(str(rank).lower(), 999)
        
        # Calculate rank values
        changed_df['new_rank_value'] = changed_df['tax_rank'].apply(get_rank_value)
        changed_df['original_rank_value'] = changed_df['original_tax_rank'].apply(get_rank_value)
        
        # Keep only rows where new rank is more specific (lower value)
        more_specific_mask = changed_df['new_rank_value'] < changed_df['original_rank_value']
        filtered_df = changed_df[more_specific_mask].copy()
        
        # Drop temporary columns
        filtered_df = filtered_df.drop(['new_rank_value', 'original_rank_value'], axis=1)
        
        specificity_filtered = len(changed_df) - len(filtered_df)
        context.log.info(f"Removed {specificity_filtered} rows where BLAST result was not more specific than original")
        
        # Log examples of kept rows with improved specificity
        if len(filtered_df) > 0:
            context.log.info("Examples of kept rows with improved specificity:")
            examples = filtered_df.head(3)
            for _, row in examples.iterrows():
                context.log.info(f"  Kept: {row['contig_name']} - {row.get('original_tax_rank', 'unknown')} → {row.get('tax_rank', 'unknown')} (tax_id: {row['original_tax_id']} → {row['tax_id']})")
    else:
        # If we don't have rank information, keep all changed taxids but log a warning
        context.log.warning("Tax rank information not available in BLAST results. Keeping all changed taxids without specificity check.")
        filtered_df = changed_df.copy()
    
    # Drop temporary string columns
    filtered_df = filtered_df.drop(['tax_id_str', 'original_tax_id_str'], axis=1)
    
    final_count = len(filtered_df)
    total_removed = initial_count - final_count
    
    context.log.info(f"Total filtered: {total_removed} rows removed, {final_count} rows kept ({final_count/initial_count*100:.1f}% retained)")
    
    return filtered_df


def filter_phages(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Filter out phage sequences from BLAST results using enhanced phage detection.
    
    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context
        
    Returns:
        DataFrame with phage sequences removed
    """
    from ..resources.common_contaminants import check_is_phage
    
    initial_count = len(df)
    
    # Apply enhanced phage detection to each row
    if 'tax_id' in df.columns and 'scientific_name' in df.columns:
        # Create a mask for sequences that ARE phages (will be filtered out)
        phage_mask = df.apply(
            lambda row: check_is_phage(
                row.get('tax_id'), 
                row.get('scientific_name', ''),
                # Create mini-lineage dict if we have taxonomic info
                {
                    'family_name': row.get('family_name', ''),
                    'genus_name': row.get('genus_name', ''),
                    'family_taxid': row.get('family_taxid', None)
                } if 'family_name' in df.columns else None
            ),
            axis=1
        )
        
        # Keep only non-phage sequences
        filtered_df = df[~phage_mask].copy()
        
        removed_count = initial_count - len(filtered_df)
        context.log.info(f"Removed {removed_count} phage sequences from BLAST results using enhanced detection")
        
        if removed_count > 0:
            # Log some examples of removed phages
            removed_examples = df[phage_mask].head(3)
            for _, row in removed_examples.iterrows():
                context.log.info(f"  Removed phage: {row['scientific_name']} (tax_id: {row['tax_id']})")
    else:
        context.log.warning("Required columns missing in BLAST results, skipping phage filtering")
        filtered_df = df.copy()
    
    return filtered_df


def filter_species_level_only(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Filter to keep only species-level taxonomic results.
    
    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context
        
    Returns:
        DataFrame with only species-level results
    """
    initial_count = len(df)
    
    # Check if we have taxonomic rank information
    if 'tax_rank' in df.columns:
        # Keep only species and subspecies level results
        species_ranks = ['species', 'subspecies']
        filtered_df = df[df['tax_rank'].str.lower().isin(species_ranks)].copy()
        
        removed_count = initial_count - len(filtered_df)
        context.log.info(f"Removed {removed_count} non-species level results")
        
        if removed_count > 0:
            # Log distribution of removed ranks
            removed_ranks = df[~df['tax_rank'].str.lower().isin(species_ranks)]['tax_rank'].value_counts()
            context.log.info("Removed taxonomic ranks:")
            for rank, count in removed_ranks.items():
                context.log.info(f"  {rank}: {count}")
    else:
        context.log.warning("No 'tax_rank' column found. Attempting to infer species level from scientific_name")
        
        # Fallback: Check if scientific name has at least two parts (genus species)
        if 'scientific_name' in df.columns:
            # Species names typically have at least 2 parts, genus-level have 1
            word_counts = df['scientific_name'].str.split().str.len()
            species_mask = word_counts >= 2
            
            # Also exclude entries that end with common non-species suffixes
            non_species_suffixes = [' sp.', ' spp.', ' cf.', ' aff.', ' nr.']
            for suffix in non_species_suffixes:
                species_mask = species_mask & ~df['scientific_name'].str.endswith(suffix)
            
            filtered_df = df[species_mask].copy()
            
            removed_count = initial_count - len(filtered_df)
            context.log.info(f"Removed {removed_count} likely non-species level results based on name pattern")
        else:
            context.log.warning("Cannot filter for species level without tax_rank or scientific_name columns")
            filtered_df = df.copy()
    
    return filtered_df


def apply_quality_filters(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Apply basic quality filters to BLAST results.

    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context

    Returns:
        DataFrame with quality-filtered results
    """
    initial_count = len(df)

    # Basic quality thresholds for contig BLAST
    filters = {
        'identity_percent': 70.0,  # Minimum 70% identity
        'alignment_length': 150,   # Minimum 150bp alignment
        'e_value': 1e-5,          # Maximum e-value
        'query_coverage': 0.3,    # Minimum 30% query coverage
    }

    context.log.info(f"Applying quality filters: {filters}")

    # Apply filters
    filtered_df = df[
        (df['identity_percent'] >= filters['identity_percent']) &
        (df['alignment_length'] >= filters['alignment_length']) &
        (df['e_value'] <= filters['e_value']) &
        (df['query_coverage'] >= filters['query_coverage'])
    ].copy()

    filtered_count = len(filtered_df)
    context.log.info(f"Quality filters removed {initial_count - filtered_count} results")

    return filtered_df


def assign_confidence_levels(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Assign confidence levels based on BLAST result quality.

    Args:
        df: DataFrame with filtered BLAST results
        context: Dagster asset execution context

    Returns:
        DataFrame with confidence levels assigned
    """

    def get_confidence_level(row):
        """Determine confidence level based on multiple criteria."""
        identity = row['identity_percent']
        evalue = row['e_value']
        alignment_len = row['alignment_length']
        query_cov = row['query_coverage']

        # High confidence thresholds
        if (identity >= 85 and evalue <= 1e-15 and
            alignment_len >= 200 and query_cov >= 0.7):
            return 'High'

        # Medium confidence thresholds
        elif (identity >= 75 and evalue <= 1e-10 and
              alignment_len >= 150 and query_cov >= 0.5):
            return 'Medium'

        # Low confidence (but still above basic quality filters)
        else:
            return 'Low'

    # Apply confidence level assignment
    df['confidence_level'] = df.apply(get_confidence_level, axis=1)

    # Add ranking for sorting (High=1, Medium=2, Low=3)
    confidence_rank = {'High': 1, 'Medium': 2, 'Low': 3}
    df['confidence_level_rank'] = df['confidence_level'].map(confidence_rank)

    # Log confidence distribution
    confidence_counts = df['confidence_level'].value_counts()
    context.log.info(f"Assigned confidence levels: {confidence_counts.to_dict()}")

    return df


def remove_redundant_matches(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Remove redundant matches, keeping the best match per contig.

    Args:
        df: DataFrame with confidence-assigned BLAST results
        context: Dagster asset execution context

    Returns:
        DataFrame with redundant matches removed
    """
    initial_count = len(df)

    # Sort by quality metrics to ensure best match is kept
    df_sorted = df.sort_values([
        'contig_name', 'confidence_level_rank', 'bit_score', 'identity_percent'
    ], ascending=[True, True, False, False])

    # Keep only the best match per contig
    filtered_df = df_sorted.drop_duplicates(subset=['contig_name'], keep='first')

    final_count = len(filtered_df)
    removed_count = initial_count - final_count

    context.log.info(f"Removed {removed_count} redundant matches, keeping best match per contig")

    return filtered_df


def filter_known_contaminants(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Filter out known laboratory contaminants using enhanced detection.
    
    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context
        
    Returns:
        DataFrame with contaminants removed
    """
    from ..resources.common_contaminants import is_known_contaminant
    
    initial_count = len(df)
    
    # Create a mask for non-contaminants (ones we want to keep)
    non_contaminant_mask = ~df.apply(
        lambda row: is_known_contaminant(
            row.get('tax_id'),
            row.get('scientific_name', ''),
            # Create mini-lineage dict if we have taxonomic info
            {
                'family_name': row.get('family_name', ''),
                'genus_name': row.get('genus_name', ''),
                'family_taxid': row.get('family_taxid', None)
            } if 'family_name' in df.columns else None
        ), 
        axis=1
    )
    
    # Apply the filter
    filtered_df = df[non_contaminant_mask].copy()
    
    # Calculate statistics
    contaminant_count = initial_count - len(filtered_df)
    contaminant_rate = (contaminant_count / initial_count * 100) if initial_count > 0 else 0
    
    # Log filtering statistics
    context.log.info(f"Contaminant filtering results:")
    context.log.info(f"  Total before filtering: {initial_count}")
    context.log.info(f"  Contaminants removed: {contaminant_count} ({contaminant_rate:.1f}%)")
    context.log.info(f"  Results after contaminant filtering: {len(filtered_df)}")
    
    # Log sample of removed contaminants if any were found
    if contaminant_count > 0:
        contaminants_removed = df[~non_contaminant_mask].copy()
        context.log.info("Sample removed contaminants:")
        sample_contaminants = contaminants_removed[['tax_id', 'scientific_name']].head(5)
        for _, row in sample_contaminants.iterrows():
            context.log.info(f"  {row['scientific_name']} (tax_id: {row['tax_id']})")
    
    return filtered_df
