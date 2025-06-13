import os
import pandas as pd
from typing import Dict, List, Tuple
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from .filtered_unknown_pathogen_asset import filtered_unknown_pathogen_asset


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_fasta_io_manager", 
    required_resource_keys={"taxonomic_data_location"},
    description="Filters FASTA sequences to retain only reads matching filtered unknown pathogen tax_ids and outputs single merged FASTA file",
)
def filtered_fasta_sequences_asset(
    context: AssetExecutionContext,
    filtered_unknown_pathogen_asset: pd.DataFrame,
) -> Dict[str, str]:
    """
    Filters FASTA sequences based on taxonomic ID matches from filtered unknown pathogen data.
    
    This asset:
    1. Extracts unique tax_ids from filtered unknown pathogen data
    2. Finds and parses contig summary files for each sample
    3. Maps contig names to taxonomic IDs
    4. Reads FASTA files and filters sequences matching the tax_ids
    5. Returns dictionary of sample names to filtered FASTA content
    
    Args:
        context: Dagster asset execution context
        filtered_unknown_pathogen_asset: Filtered unknown pathogen data
        
    Returns:
        Dictionary where keys are sample names and values are filtered FASTA content strings
    """
    context.log.info(f"Processing {len(filtered_unknown_pathogen_asset)} filtered unknown pathogen records")
    
    if filtered_unknown_pathogen_asset.empty:
        context.log.warning("No filtered unknown pathogen data available")
        return {}
    
    # Get unique tax_ids to filter for
    target_tax_ids = set(str(tax_id) for tax_id in filtered_unknown_pathogen_asset['tax_id'].unique())
    context.log.info(f"Filtering for {len(target_tax_ids)} unique tax_ids: {sorted(list(target_tax_ids))}")
    
    # Get input directory path
    input_dir = context.resources.taxonomic_data_location.get_directory_path()
    partition_key = context.partition_key
    batch_dir = os.path.join(input_dir, partition_key)
    
    if not os.path.exists(batch_dir):
        context.log.error(f"Batch directory not found: {batch_dir}")
        return {}
    
    # Get unique samples from filtered data
    samples = filtered_unknown_pathogen_asset['sample_name'].unique()
    context.log.info(f"Processing {len(samples)} samples: {list(samples)}")
    
    all_filtered_sequences = []
    total_sequences = 0
    total_length = 0
    processed_samples = 0
    
    for sample in samples:
        context.log.info(f"Processing sample: {sample}")
        
        # Find contig summary and FASTA files for this sample
        contig_summary_file, fasta_file = find_sample_files(batch_dir, sample, context)
        
        if not contig_summary_file or not fasta_file:
            context.log.warning(f"Missing files for sample {sample}")
            continue
            
        # Process this sample and get filtered sequences
        sample_sequences = process_sample_fasta_sequences(
            sample, contig_summary_file, fasta_file, target_tax_ids, 
            filtered_unknown_pathogen_asset, context
        )
        
        if sample_sequences:
            all_filtered_sequences.extend(sample_sequences)
            processed_samples += 1
            
            # Count sequences and length for this sample
            seq_count = len(sample_sequences)
            seq_length = sum(len(seq['sequence']) for seq in sample_sequences)
            total_sequences += seq_count
            total_length += seq_length
            
            context.log.info(f"Sample {sample}: {seq_count} filtered sequences, {seq_length:,} bp")
    
    # Create merged FASTA content
    if all_filtered_sequences:
        merged_fasta_lines = []
        for seq_info in all_filtered_sequences:
            merged_fasta_lines.append(f">{seq_info['header']}")
            merged_fasta_lines.append(seq_info['sequence'])
        
        merged_fasta_content = '\n'.join(merged_fasta_lines) + '\n'
        
        context.log.info(f"FASTA filtering complete:")
        context.log.info(f"  Processed samples: {processed_samples}")
        context.log.info(f"  Total filtered sequences: {total_sequences}")
        context.log.info(f"  Total sequence length: {total_length:,} bp")
        
        # Return single merged file
        return {"filtered_contigs": merged_fasta_content}
    else:
        context.log.warning("No filtered sequences found in any sample")
        return {}


def find_sample_files(batch_dir: str, sample: str, context: AssetExecutionContext) -> Tuple[str, str]:
    """Find contig summary and FASTA files for a given sample."""
    contig_summary_file = None
    fasta_file = None
    
    # Look for files matching the sample pattern
    for filename in os.listdir(batch_dir):
        if filename.startswith(sample) and filename.endswith('_contigs_summary.csv'):
            contig_summary_file = os.path.join(batch_dir, filename)
        elif filename.startswith(sample) and filename.endswith('_contigs.fasta'):
            fasta_file = os.path.join(batch_dir, filename)
    
    if contig_summary_file:
        context.log.info(f"Found contig summary: {os.path.basename(contig_summary_file)}")
    else:
        context.log.warning(f"No contig summary file found for sample {sample}")
        
    if fasta_file:
        context.log.info(f"Found FASTA file: {os.path.basename(fasta_file)}")
    else:
        context.log.warning(f"No FASTA file found for sample {sample}")
    
    return contig_summary_file, fasta_file


def process_sample_fasta_sequences(
    sample: str, 
    contig_summary_file: str, 
    fasta_file: str, 
    target_tax_ids: set, 
    pathogen_data: pd.DataFrame,
    context: AssetExecutionContext
) -> List[Dict[str, str]]:
    """Process FASTA file for a single sample, filtering by tax_ids and returning list of sequence dictionaries."""
    
    try:
        # Read contig summary to map contig names to tax_ids
        contig_df = pd.read_csv(contig_summary_file)
        context.log.info(f"Loaded {len(contig_df)} contigs from summary file")
        
        # Create mapping from contig name to tax_ids (both NT and NR)
        contig_to_tax_ids = {}
        for _, row in contig_df.iterrows():
            contig_name = row['contig_name']
            nt_tax_id = str(row.get('NT.species_taxid', ''))
            nr_tax_id = str(row.get('NR.species_taxid', ''))
            
            # Store both NT and NR tax_ids if they exist and are not negative/empty
            tax_ids = set()
            if nt_tax_id and nt_tax_id != 'nan' and not nt_tax_id.startswith('-'):
                tax_ids.add(nt_tax_id)
            if nr_tax_id and nr_tax_id != 'nan' and not nr_tax_id.startswith('-'):
                tax_ids.add(nr_tax_id)
                
            if tax_ids:
                contig_to_tax_ids[contig_name] = tax_ids
        
        context.log.info(f"Mapped {len(contig_to_tax_ids)} contigs to tax_ids")
        
        # Find contigs that match our target tax_ids
        matching_contigs = set()
        tax_id_matches = {}
        
        for contig_name, tax_ids in contig_to_tax_ids.items():
            matching_tax_ids = tax_ids.intersection(target_tax_ids)
            if matching_tax_ids:
                matching_contigs.add(contig_name)
                # Store which tax_ids this contig matches for logging
                for tax_id in matching_tax_ids:
                    if tax_id not in tax_id_matches:
                        tax_id_matches[tax_id] = []
                    tax_id_matches[tax_id].append(contig_name)
        
        context.log.info(f"Found {len(matching_contigs)} contigs matching target tax_ids")
        
        # Log matches by tax_id
        for tax_id, contigs in tax_id_matches.items():
            # Get pathogen name
            pathogen_name = "Unknown"
            matching_pathogen = pathogen_data[pathogen_data['tax_id'].astype(str) == tax_id]
            if not matching_pathogen.empty:
                pathogen_name = matching_pathogen.iloc[0]['name']
            
            context.log.info(f"  Tax_id {tax_id} ({pathogen_name}): {len(contigs)} contigs")
        
        if not matching_contigs:
            context.log.info(f"No matching contigs found for sample {sample}")
            return []
        
        # Read FASTA file and filter sequences
        filtered_sequences = parse_and_filter_fasta_to_list(fasta_file, matching_contigs, sample, context)
        
        return filtered_sequences
        
    except Exception as e:
        context.log.error(f"Error processing sample {sample}: {str(e)}")
        return []


def parse_and_filter_fasta_to_list(fasta_file: str, matching_contigs: set, sample: str, context: AssetExecutionContext) -> List[Dict[str, str]]:
    """Parse FASTA file and return filtered sequences as list of dictionaries."""
    filtered_sequences = []
    
    try:
        with open(fasta_file, 'r') as f:
            current_header = None
            current_sequence = ""
            
            for line in f:
                line = line.strip()
                if line.startswith('>'):
                    # Process previous sequence if it was a match
                    if current_header and current_header in matching_contigs:
                        # Add sample prefix to contig header to avoid name conflicts
                        modified_header = f"{sample}_{current_header}"
                        filtered_sequences.append({
                            'header': modified_header,
                            'sequence': current_sequence
                        })
                    
                    # Start new sequence
                    current_header = line[1:]  # Remove '>' prefix
                    current_sequence = ""
                else:
                    current_sequence += line
            
            # Process last sequence
            if current_header and current_header in matching_contigs:
                modified_header = f"{sample}_{current_header}"
                filtered_sequences.append({
                    'header': modified_header,
                    'sequence': current_sequence
                })
        
        context.log.info(f"Filtered {len(filtered_sequences)} sequences from FASTA file")
        
        return filtered_sequences
        
    except Exception as e:
        context.log.error(f"Error reading FASTA file {fasta_file}: {str(e)}")
        return []