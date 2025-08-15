import os
import requests
import pandas as pd
from typing import Dict
from dagster import AssetExecutionContext, asset, get_dagster_logger

from ..partitions import batch_partitions
from ..resources.common_contaminants import is_known_contaminant
from .filter_contigs_unknown import filter_contigs_unknown


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    required_resource_keys={"output_data_location"},
    description="Execute BLAST searches via REST API and convert JSON results to CSV format",
)
def contig_blast_executor(
    context: AssetExecutionContext,
    filter_contigs_unknown: Dict[str, str],
) -> pd.DataFrame:
    """
    Execute BLAST searches via REST API and convert results to CSV format.
    
    This asset:
    1. Takes filtered FASTA sequences from filtered_fasta_sequences_asset
    2. Sends FASTA file to BLAST API endpoint
    3. Receives structured JSON response with alignment results
    4. Converts JSON to DataFrame and returns CSV-compatible format
    
    Args:
        context: Dagster asset execution context
        filtered_fasta_sequences_asset: Dictionary with filtered FASTA content
        
    Returns:
        DataFrame with BLAST results in tabular format
    """
    logger = get_dagster_logger()
    
    if not filter_contigs_unknown:
        context.log.warning("No filtered FASTA sequences available for BLAST")
        return pd.DataFrame()
    
    # Get the filtered contigs FASTA content
    if "filtered_contigs" not in filter_contigs_unknown:
        context.log.warning("No filtered_contigs found in FASTA sequences")
        return pd.DataFrame()
    
    fasta_content = filter_contigs_unknown["filtered_contigs"]
    
    # Count sequences in FASTA
    seq_count = fasta_content.count('>')
    context.log.info(f"Sending {seq_count} sequences to BLAST API")
    
    if seq_count == 0:
        context.log.warning("No sequences found in FASTA content")
        return pd.DataFrame()
    
    # Create temporary file for BLAST API
    partition_key = context.partition_key
    temp_dir = os.path.join("/tmp", f"blast_{partition_key}")
    os.makedirs(temp_dir, exist_ok=True)
    temp_fasta_file = os.path.join(temp_dir, "filtered_contigs.fasta")
    
    try:
        # Write FASTA content to temporary file
        with open(temp_fasta_file, 'w') as f:
            f.write(fasta_content)
        
        context.log.info(f"Created temporary FASTA file: {temp_fasta_file}")
        
        # Call BLAST API
        blast_results = call_blast_api(temp_fasta_file, context)
        
        if not blast_results:
            context.log.warning("No BLAST results returned from API")
            return pd.DataFrame()
        
        # Convert JSON results to DataFrame
        blast_df = convert_blast_results_to_dataframe(blast_results, context)
        
        context.log.info(f"BLAST analysis complete: {len(blast_df)} results")
        
        return blast_df
        
    except Exception as e:
        context.log.error(f"Error in BLAST execution: {str(e)}")
        raise e
    finally:
        # Cleanup temporary file
        if os.path.exists(temp_fasta_file):
            os.remove(temp_fasta_file)
            context.log.info(f"Cleaned up temporary file: {temp_fasta_file}")


def call_blast_api(fasta_file_path: str, context: AssetExecutionContext) -> dict:
    """
    Call the BLAST API with the provided FASTA file.
    
    Args:
        fasta_file_path: Path to the FASTA file
        context: Dagster asset execution context
        
    Returns:
        Dictionary containing BLAST API response
    """
    api_url = "http://10.3.127.10:3300/blast"
    
    try:
        # Prepare the request
        files = {
            'query': ('filtered_contigs.fasta', open(fasta_file_path, 'rb'), 'text/plain')
        }
        
        data = {
            'db': 'nt_viruses',
            'max_target_seqs': 3,
            'evalue': '1e-10'
        }
        
        context.log.info(f"Calling BLAST API: {api_url}")
        context.log.info(f"Parameters: {data}")
        
        # Make the API request
        response = requests.post(api_url, files=files, data=data, timeout=1800)  # 30 min timeout
        
        if response.status_code == 200:
            result = response.json()
            
            if result.get('success'):
                context.log.info(f"BLAST API success: {result.get('total_hits', 0)} hits found")
                return result
            else:
                context.log.error(f"BLAST API returned success=false: {result}")
                return {}
        else:
            context.log.error(f"BLAST API request failed with status {response.status_code}: {response.text}")
            return {}
            
    except requests.exceptions.Timeout:
        context.log.error("BLAST API request timed out after 30 minutes")
        return {}
    except requests.exceptions.RequestException as e:
        context.log.error(f"BLAST API request failed: {str(e)}")
        return {}
    except Exception as e:
        context.log.error(f"Error calling BLAST API: {str(e)}")
        return {}
    finally:
        # Close the file
        if 'files' in locals():
            files['query'][1].close()


def convert_blast_results_to_dataframe(blast_results: dict, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Convert BLAST JSON results to pandas DataFrame.
    
    Args:
        blast_results: Dictionary containing BLAST API response
        context: Dagster asset execution context
        
    Returns:
        DataFrame with BLAST results
    """
    if not blast_results.get('results'):
        context.log.warning("No results found in BLAST response")
        return pd.DataFrame()
    
    results = blast_results['results']
    context.log.info(f"Converting {len(results)} BLAST results to DataFrame")
    
    # Create DataFrame from results
    df = pd.DataFrame(results)
    
    # Add additional columns for context
    df['blast_database'] = blast_results.get('parameters', {}).get('database', 'nt_viruses')
    df['blast_evalue_threshold'] = blast_results.get('parameters', {}).get('evalue', '1e-10')
    df['blast_max_targets'] = blast_results.get('parameters', {}).get('max_target_seqs', 3)
    
    # Filter out Caudoviricetes and other known contaminants before further processing
    initial_count = len(df)
    context.log.info(f"Checking {initial_count} BLAST results for known contaminants")
    
    # Create a mask for results that are NOT contaminants (ones we want to keep)
    try:
        from ..resources.common_contaminants import is_known_contaminant
        
        non_contaminant_mask = ~df.apply(
            lambda row: is_known_contaminant(
                row.get('subject_tax_id'),
                row.get('subject_sci_name', ''),
                # Create mini-lineage dict if we have taxonomic info
                {
                    'family_name': row.get('subject_family_name', ''),
                    'genus_name': row.get('subject_genus_name', ''),
                    'family_taxid': row.get('subject_family_taxid', None)
                } if 'subject_family_name' in df.columns else None
            ), 
            axis=1
        )
        
        # Apply the filter
        df = df[non_contaminant_mask].copy()
        
        # Log filtering results
        filtered_count = initial_count - len(df)
        if filtered_count > 0:
            context.log.info(f"Filtered out {filtered_count} BLAST results matching known contaminants")
            context.log.info(f"Remaining BLAST results after contaminant filtering: {len(df)}")
            
            # Show examples of what was filtered (for debugging)
            contaminants = pd.DataFrame(results)[~non_contaminant_mask]
            if not contaminants.empty:
                for idx, row in contaminants.head(5).iterrows():
                    tax_id = row.get('subject_tax_id')
                    name = row.get('subject_sci_name', 'Unknown')
                    context.log.info(f"  Filtered contaminant: {name} (tax_id: {tax_id})")
    except Exception as e:
        context.log.warning(f"Error during contaminant filtering: {str(e)}")
        context.log.warning("Continuing with unfiltered results")
    
    # Calculate additional metrics
    df['query_coverage'] = df['qcovs'] / 100.0  # Convert percentage to decimal
    df['subject_coverage'] = (df['alignment_length'] / df['subject_length']) * 100.0
    
    # Extract sample name from query_id (format: "S4_M_NODE_10_length_2818_cov_3.843648:1298633")
    df['sample_name'] = df['query_id'].str.split('_').str[0]
    
    # Extract contig info from query_id
    df['contig_name'] = df['query_id'].str.split(':').str[0]
    df['original_tax_id'] = df['query_id'].str.split(':').str[1]
    
    # Rename columns to match expected schema
    column_mapping = {
        'query_id': 'query_id',
        'subject_id': 'subject_id', 
        'subject_tax_id': 'tax_id',
        'subject_sci_name': 'scientific_name',
        'subject_common_name': 'common_name',
        'percent_identity': 'identity_percent',
        'alignment_length': 'alignment_length',
        'evalue': 'e_value',
        'bit_score': 'bit_score',
        'query_coverage': 'query_coverage',
        'subject_coverage': 'subject_coverage',
        'blast_database': 'blast_database',
        'query_length': 'contig_length',
        'subject_length': 'subject_length',
        'subject_title': 'subject_description',
        'mismatches': 'mismatches',
        'gap_opens': 'gap_opens',
        'q_start': 'q_start',
        'q_end': 'q_end',
        's_start': 's_start',
        's_end': 's_end'
    }
    
    # Select and rename columns
    df = df.rename(columns=column_mapping)
    
    # Select final columns
    final_columns = [
        'query_id', 'subject_id', 'tax_id', 'scientific_name', 'common_name',
        'identity_percent', 'alignment_length', 'e_value', 'bit_score',
        'query_coverage', 'subject_coverage', 'blast_database',
        'sample_name', 'contig_name', 'original_tax_id', 'contig_length',
        'subject_length', 'subject_description', 'mismatches', 'gap_opens',
        'q_start', 'q_end', 's_start', 's_end'
    ]
    
    # Ensure all expected columns exist
    for col in final_columns:
        if col not in df.columns:
            df[col] = None
    
    df = df[final_columns]
    
    # Log summary statistics
    context.log.info(f"DataFrame created with {len(df)} rows and {len(df.columns)} columns")
    context.log.info(f"Identity range: {df['identity_percent'].min():.2f}% - {df['identity_percent'].max():.2f}%")
    context.log.info(f"E-value range: {df['e_value'].min():.2e} - {df['e_value'].max():.2e}")
    context.log.info(f"Unique taxa: {df['tax_id'].nunique()}")
    context.log.info(f"Unique samples: {df['sample_name'].nunique()}")
    
    return df