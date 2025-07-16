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

    # Remove self-matches where BLAST tax_id equals original_tax_id
    # filtered_df = remove_self_matches(contig_blast_executor, context)
    filtered_df = contig_blast_executor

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


def remove_self_matches(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Remove rows where BLAST result tax_id matches the original_tax_id.

    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context

    Returns:
        DataFrame with self-matches removed
    """
    initial_count = len(df)

    # Convert both tax_id columns to string for comparison
    df = df.copy()
    df['tax_id_str'] = df['tax_id'].astype(str)
    df['original_tax_id_str'] = df['original_tax_id'].astype(str)

    # Remove rows where tax_id matches original_tax_id
    filtered_df = df[df['tax_id_str'] != df['original_tax_id_str']].copy()

    # Drop temporary columns
    filtered_df = filtered_df.drop(['tax_id_str', 'original_tax_id_str'], axis=1)

    removed_count = initial_count - len(filtered_df)
    context.log.info(f"Removed {removed_count} self-matches where BLAST tax_id equals original_tax_id")

    if removed_count > 0:
        # Log some examples of removed self-matches
        removed_examples = df[df['tax_id_str'] == df['original_tax_id_str']].head(3)
        for _, row in removed_examples.iterrows():
            context.log.info(f"  Removed self-match: {row['contig_name']} (tax_id: {row['tax_id']})")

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
    Filter out known laboratory contaminants and phages.
    
    Args:
        df: DataFrame with BLAST results
        context: Dagster asset execution context
        
    Returns:
        DataFrame with contaminants removed
    """
    initial_count = len(df)
    
    # Create a mask for non-contaminants (ones we want to keep)
    non_contaminant_mask = ~df.apply(
        lambda row: is_known_contaminant(int(row['tax_id']), row['scientific_name']), 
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
