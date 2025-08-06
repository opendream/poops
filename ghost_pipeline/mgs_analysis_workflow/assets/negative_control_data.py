import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from .filter_taxon_data import filter_taxon_data


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    description="Extracts water control samples (negative controls) from filtered taxonomic data"
)
def negative_control_data(
    context: AssetExecutionContext,
    filter_taxon_data: pd.DataFrame
) -> pd.DataFrame:
    """
    Creates a dataset containing only water control samples (negative controls) from filtered taxonomic data.
    
    This asset filters the output of filter_taxon_data to include only rows where "water_control" equals "Yes".
    It provides a focused view of what organisms are present in negative controls for quality control analysis.
    
    Args:
        context: Dagster asset execution context
        filter_taxon_data: Filtered taxonomic data with water_control column
        
    Returns:
        DataFrame containing only water control samples
    """
    context.log.info(f"Processing {len(filter_taxon_data)} filtered taxonomic data records to extract negative controls")
    
    if filter_taxon_data.empty:
        context.log.warning("Input filtered taxonomic data is empty")
        return pd.DataFrame()
    
    # Check if water_control column exists
    if "water_control" not in filter_taxon_data.columns:
        context.log.error("water_control column not found in filter_taxon_data")
        return pd.DataFrame()
    
    # Filter rows where water_control equals "Yes"
    negative_controls = filter_taxon_data[filter_taxon_data["water_control"] == "Yes"].copy()
    
    # Log statistics
    total_samples = filter_taxon_data["sample_name"].nunique()
    negative_control_samples = negative_controls["sample_name"].nunique()
    negative_control_records = len(negative_controls)
    
    context.log.info(f"Negative control statistics:")
    context.log.info(f"  Total samples: {total_samples}")
    context.log.info(f"  Negative control samples: {negative_control_samples}")
    context.log.info(f"  Negative control records: {negative_control_records}")
    
    # Log top organisms found in negative controls
    if not negative_controls.empty:
        organism_counts = negative_controls.groupby("name").size().sort_values(ascending=False)
        context.log.info("Top organisms found in negative controls:")
        for i, (organism, count) in enumerate(organism_counts.head(10).items()):
            context.log.info(f"  {i+1}. {organism}: {count} occurrences")
    
    return negative_controls
