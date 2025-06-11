import pandas as pd
from dagster import asset, AssetExecutionContext
from ..partitions import batch_partitions
from .pathogen_classifier import known_pathogen_asset


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    description="List of all unique pathogens detected in each sample that have passed the minimum positive inclusion criteria"
)
def positive_detection_asset(
    context: AssetExecutionContext,
    known_pathogen_asset: pd.DataFrame
) -> pd.DataFrame:
    """
    Creates a positive detection list for known pathogens that meet the inclusion criteria.
    
    Applies positive inclusion criteria to known pathogens and adds decision, 
    confidence, and source columns to create the positive detection dataset.
    
    Args:
        context: Dagster asset execution context
        known_pathogen_asset: Known pathogens from the pathogen classifier
        
    Returns:
        DataFrame with positive detections including decision, confidence, and source columns
    """
    context.log.info(f"Processing {len(known_pathogen_asset)} known pathogen records")
    
    # Apply positive inclusion criteria
    # (nt_rpm >= 1 || nr_rpm >= 1 || nt_count >= 3 || nt_contigs >= 3) 
    # && nt_z_score >= 1
    # && nt_alignment_length >= 50 
    # && nt_percent_identity >= 85
    # && nt_e_value <= 10^-5
    
    positive_mask = (
        (
            (known_pathogen_asset['nt_rpm'] >= 1) |
            (known_pathogen_asset['nr_rpm'] >= 1) |
            (known_pathogen_asset['nt_count'] >= 3) |
            (known_pathogen_asset['nt_contigs'] >= 3)
        ) &
        (known_pathogen_asset['nt_z_score'] >= 1) &
        (known_pathogen_asset['nt_alignment_length'] >= 50) &
        (known_pathogen_asset['nt_percent_identity'] >= 85) &
        (known_pathogen_asset['nt_e_value'] <= 1e-5)
    )
    
    # Create positive detection dataframe
    positive_detections = known_pathogen_asset[positive_mask].copy()
    
    # Add required columns
    positive_detections['decision'] = 1  # All records here are positive
    positive_detections['confidence'] = 'H'  # High confidence for known pathogens
    positive_detections['source'] = 'known_pathogen_wf'
    
    # Select only required columns
    output_columns = [
        'sample_name', 'base_sample', 'tax_id', 'name', 
        'category', 'decision', 'confidence', 'source'
    ]
    
    positive_detections = positive_detections[output_columns]
    
    # Log statistics
    total_known = len(known_pathogen_asset)
    total_positive = len(positive_detections)
    context.log.info(f"Positive detection results:")
    context.log.info(f"  Total known pathogens: {total_known}")
    context.log.info(f"  Positive detections: {total_positive} ({total_positive/total_known*100:.1f}%)")
    
    # Log sample counts by category
    if not positive_detections.empty:
        category_counts = positive_detections.groupby('category').size()
        context.log.info("Positive detections by category:")
        for category, count in category_counts.items():
            context.log.info(f"  {category}: {count}")
    
    return positive_detections