import pandas as pd
import requests
from io import StringIO
from dagster import asset, AssetExecutionContext


@asset(
    description="Download and load virus-host raw data from virushostdb",
    compute_kind="pandas"
)
def virus_host_raw_data(context: AssetExecutionContext) -> pd.DataFrame:
    """
    Download raw virus-host data directly from the virushostdb source.
    
    Args:
        context: Dagster asset execution context
        
    Returns:
        DataFrame containing raw virus-host data
    """
    url = "https://www.genome.jp/ftp/db/virushostdb/virushostdb.daily.tsv"
    
    context.log.info(f"Downloading virus-host database from {url}")
    
    try:
        response = requests.get(url, timeout=300)
        response.raise_for_status()
        
        # Read TSV data
        df = pd.read_csv(StringIO(response.text), sep='\t', low_memory=False)
        
        context.log.info(f"Downloaded {len(df)} virus-host records")
        context.log.info(f"Columns: {df.columns.tolist()}")
        
        # Clean column names (replace spaces with underscores)
        df.columns = df.columns.str.replace(' ', '_').str.lower()
        
        # Remove rows with missing critical data
        initial_count = len(df)
        df = df.dropna(subset=['virus_tax_id', 'host_tax_id'])
        context.log.info(f"Removed {initial_count - len(df)} rows with missing tax IDs")
        
        # Convert tax IDs to string for consistency
        df['virus_tax_id'] = df['virus_tax_id'].astype(str).str.strip()
        df['host_tax_id'] = df['host_tax_id'].astype(str).str.strip()
        
        context.log.info(f"Final dataset: {len(df)} records")
        context.log.info(f"Unique viruses: {df['virus_tax_id'].nunique()}")
        context.log.info(f"Unique hosts: {df['host_tax_id'].nunique()}")
        
        return df
        
    except Exception as e:
        context.log.error(f"Failed to download virus-host data: {str(e)}")
        raise


@asset(
    description="Process and clean virus-host data for downstream analysis",
    compute_kind="pandas"
)
def virus_host_processed_data(
    context: AssetExecutionContext,
    virus_host_raw_data: pd.DataFrame
) -> pd.DataFrame:
    """
    Process the raw virus-host data by cleaning and standardizing columns.
    
    Args:
        context: Dagster asset execution context
        virus_host_raw_data: Raw DataFrame from database
        
    Returns:
        Processed DataFrame with standardized columns
    """
    # Create a copy for processing
    df = virus_host_raw_data.copy()
    
    # Remove rows with missing critical data
    initial_count = len(df)
    df = df.dropna(subset=['virus_tax_id', 'host_tax_id'])
    context.log.info(f"Removed {initial_count - len(df)} rows with missing tax IDs")
    
    # Convert tax IDs to string for consistency
    df['virus_tax_id'] = df['virus_tax_id'].astype(str).str.strip()
    df['host_tax_id'] = df['host_tax_id'].astype(str).str.strip()
    
    # Clean and standardize text fields
    text_columns = ['virus_name', 'host_name', 'evidence']
    for col in text_columns:
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip()
            df[col] = df[col].replace('nan', None)
    
    # Handle RefSeq IDs (split comma-separated values if needed)
    if 'refseq_id' in df.columns:
        df['refseq_id'] = df['refseq_id'].astype(str).str.strip()
        df['refseq_id'] = df['refseq_id'].replace('nan', None)
    
    # Select only the columns we need for downstream processing
    essential_columns = [
        'virus_tax_id', 'virus_name', 'virus_lineage',
        'host_tax_id', 'host_name', 'host_lineage',
        'refseq_id', 'evidence'
    ]
    
    # Keep only columns that exist in the DataFrame
    available_columns = [col for col in essential_columns if col in df.columns]
    df = df[available_columns]
    
    context.log.info(f"Processed {len(df)} records")
    context.log.info(f"Final columns: {df.columns.tolist()}")
    
    return df


@asset(
    description="Filter virus-host data for specific target host species",
    compute_kind="pandas"
)
def virus_host_filtered_data(
    context: AssetExecutionContext,
    virus_host_processed_data: pd.DataFrame
) -> pd.DataFrame:
    """
    Filter virus-host data for target species of interest.
    
    Args:
        context: Dagster asset execution context
        virus_host_processed_data: Processed DataFrame
        
    Returns:
        Filtered DataFrame containing only target species
    """
    # Define target species (can be configured as a resource later)
    target_species = {
        '9606': 'Homo sapiens',     # Human
        '9823': 'Sus scrofa',       # Pig
        '9031': 'Gallus gallus'     # Chicken
    }
    
    context.log.info(f"Filtering for target species: {list(target_species.values())}")
    
    # Filter based on host tax ID or host name
    tax_id_filter = virus_host_processed_data['host_tax_id'].isin(target_species.keys())
    name_filter = virus_host_processed_data['host_name'].isin(target_species.values())
    
    filtered_df = virus_host_processed_data[tax_id_filter | name_filter].copy()
    
    # Log filtering results
    context.log.info(f"Original records: {len(virus_host_processed_data)}")
    context.log.info(f"Filtered records: {len(filtered_df)}")
    context.log.info(f"Unique viruses in filtered data: {filtered_df['virus_tax_id'].nunique()}")
    
    # Log host distribution
    if 'host_name' in filtered_df.columns:
        host_counts = filtered_df['host_name'].value_counts()
        context.log.info(f"Host distribution: {host_counts.to_dict()}")
    
    return filtered_df


@asset(
    description="Create virus-host lookup table with aggregated host information",
    compute_kind="pandas"
)
def virus_host_lookup(
    context: AssetExecutionContext,
    virus_host_filtered_data: pd.DataFrame
) -> pd.DataFrame:
    """
    Create a lookup table with aggregated host information per virus.
    
    Args:
        context: Dagster asset execution context
        virus_host_filtered_data: Filtered DataFrame
        
    Returns:
        Lookup DataFrame with aggregated host information
    """
    # Group by virus and aggregate host information
    aggregated = virus_host_filtered_data.groupby('virus_tax_id').agg({
        'virus_name': 'first',
        'virus_lineage': 'first',
        'host_tax_id': lambda x: list(x.unique()),
        'host_name': lambda x: list(x.unique()),
    }).reset_index()
    
    # Rename columns to match specification
    aggregated.rename(columns={
        'virus_tax_id': 'tax_id',
        'host_tax_id': 'host_ids',
        'host_name': 'host_names'
    }, inplace=True)
    
    # Add host count
    aggregated['host_count'] = aggregated['host_ids'].apply(len)
    
    # Select final columns as specified in the issue
    final_columns = ['tax_id', 'host_ids', 'host_names', 'host_count']
    lookup_df = aggregated[final_columns].copy()
    
    # Log summary statistics
    context.log.info(f"Created lookup table with {len(lookup_df)} unique viruses")
    context.log.info(f"Average hosts per virus: {lookup_df['host_count'].mean():.2f}")
    context.log.info(f"Max hosts per virus: {lookup_df['host_count'].max()}")
    context.log.info(f"Min hosts per virus: {lookup_df['host_count'].min()}")
    
    # Log some example records
    context.log.info("Sample lookup records:")
    for _, row in lookup_df.head(3).iterrows():
        context.log.info(f"  Virus {row['tax_id']}: {row['host_count']} hosts - {row['host_names']}")
    
    return lookup_df