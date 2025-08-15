import os
import glob
import pandas as pd
from typing import Dict, List, Tuple, Set
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from ..resources.common_contaminants import is_known_contaminant
from .filter_unknown_pathogens import filter_unknown_pathogens

# Configuration: Maximum number of contigs to keep per tax_id per sample
MAX_CONTIGS_PER_TAXID = int(os.getenv("MAX_CONTIGS_PER_TAXID", "3"))


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_fasta_io_manager",
    required_resource_keys={"taxonomic_data_location"},
    description="Filters FASTA sequences to retain only reads matching filtered unknown pathogen tax_ids and outputs single merged FASTA file",
)
def filter_contigs_unknown(
    context: AssetExecutionContext,
    filter_unknown_pathogens: pd.DataFrame,
) -> Dict[str, str]:
    """
    Filters FASTA sequences based on taxonomic ID matches from filtered unknown pathogen data.

    This asset:
    1. F1: Unknown pathogen file with columns: sample_name (A) and tax_id (B)
    2. F2n: Sample summary files (e.g., S4_M_S12_contigs_summary.csv) with columns: contig_name (C), NT.species_taxid (D), NR.species_taxid (E)
    3. F3: Contigs FASTA files containing all known/unknown pathogen contigs
    
    Process:
    - Iterate over unique sample names (A) from F1
    - Find matching F2n file (e.g., A=S4_M matches S4_M_*_contigs_summary.csv)
    - Filter contigs where D or E matches any tax_id (B) for that sample
    - Extract filtered contigs from F3 and merge into single FASTA
    - Format: {sample_name}_{original_contig_name}:{matching_tax_id}

    Args:
        context: Dagster asset execution context
        filtered_unknown_pathogen_asset: Filtered unknown pathogen data (F1)

    Returns:
        Dictionary with single key "filtered_contigs" containing merged FASTA content
    """
    context.log.info(f"Processing {len(filter_unknown_pathogens)} filtered unknown pathogen records")

    if filter_unknown_pathogens.empty:
        context.log.warning("No filtered unknown pathogen data available")
        return {}

    # Get input directory path
    input_dir = context.resources.taxonomic_data_location.get_directory_path()
    partition_key = context.partition_key
    
    # Check if partition_key is the base directory name - this means we're processing files directly from input_dir
    if partition_key == os.path.basename(input_dir):
        batch_dir = input_dir
    else:
        batch_dir = os.path.join(input_dir, partition_key)

    if not os.path.exists(batch_dir):
        context.log.error(f"Batch directory not found: {batch_dir}")
        return {}

    # Group tax_ids by sample_name from F1
    sample_to_tax_ids = {}
    for sample_name, group in filter_unknown_pathogens.groupby('sample_name'):
        tax_ids = set(str(tax_id) for tax_id in group['tax_id'].unique())
        sample_to_tax_ids[sample_name] = tax_ids
        context.log.info(f"Sample {sample_name}: {len(tax_ids)} unique tax_ids")

    # Process each sample
    all_filtered_sequences = []
    total_sequences = 0
    processed_samples = 0

    for sample_name, target_tax_ids in sample_to_tax_ids.items():
        context.log.info(f"Processing sample: {sample_name} with {len(target_tax_ids)} tax_ids")

        # Find F2n file (contigs summary) for this sample
        summary_pattern = os.path.join(batch_dir, f"{sample_name}_*_contigs_summary.csv")
        summary_files = glob.glob(summary_pattern)
        
        if not summary_files:
            context.log.warning(f"No contig summary file found for sample {sample_name} with pattern: {summary_pattern}")
            continue
            
        if len(summary_files) > 1:
            context.log.warning(f"Multiple summary files found for {sample_name}, using first: {summary_files[0]}")
        
        summary_file = summary_files[0]
        context.log.info(f"Found contig summary: {os.path.basename(summary_file)}")

        # Find corresponding FASTA file (F3)
        fasta_base = os.path.basename(summary_file).replace('_contigs_summary.csv', '_contigs.fasta')
        fasta_file = os.path.join(batch_dir, fasta_base)
        
        if not os.path.exists(fasta_file):
            context.log.warning(f"FASTA file not found: {fasta_file}")
            continue

        # Process this sample
        sample_sequences = process_sample_contigs(
            sample_name, summary_file, fasta_file, target_tax_ids, context
        )

        if sample_sequences:
            all_filtered_sequences.extend(sample_sequences)
            processed_samples += 1
            total_sequences += len(sample_sequences)
            context.log.info(f"Sample {sample_name}: {len(sample_sequences)} filtered sequences")

    # Create merged FASTA content
    if all_filtered_sequences:
        merged_fasta_lines = []
        for seq_info in all_filtered_sequences:
            # Format: {sample_name}_{original_contig_name}:{matching_tax_id}
            header = f">{seq_info['sample_name']}_{seq_info['contig_name']}:{seq_info['tax_id']}"
            merged_fasta_lines.append(header)
            merged_fasta_lines.append(seq_info['sequence'])

        merged_fasta_content = '\n'.join(merged_fasta_lines) + '\n'

        context.log.info(f"FASTA filtering complete:")
        context.log.info(f"  Processed samples: {processed_samples}")
        context.log.info(f"  Total filtered sequences: {total_sequences}")

        return {"filtered_contigs": merged_fasta_content}
    else:
        context.log.warning("No filtered sequences found in any sample")
        return {}


def process_sample_contigs(
    sample_name: str,
    summary_file: str,
    fasta_file: str,
    target_tax_ids: Set[str],
    context: AssetExecutionContext
) -> List[Dict[str, str]]:
    """
    Process contigs for a single sample, filtering by tax_ids.
    
    Args:
        sample_name: Sample name (A)
        summary_file: Path to contig summary CSV (F2n)
        fasta_file: Path to contig FASTA file (F3)
        target_tax_ids: Set of tax_ids to filter for (B)
        context: Dagster context
        
    Returns:
        List of filtered sequence dictionaries
    """
    try:
        # Read contig summary (F2n)
        contig_df = pd.read_csv(summary_file)
        context.log.info(f"Loaded {len(contig_df)} contigs from summary file")

        # Find contigs where NT or NR tax_id matches target tax_ids
        matching_contigs = {}  # contig_name -> matching_tax_id
        contig_lengths = {}   # contig_name -> length
        contaminant_count = 0
        
        for _, row in contig_df.iterrows():
            contig_name = row['contig_name']  # Column C
            nt_tax_id = str(row.get('NT.species_taxid', ''))  # Column D
            nr_tax_id = str(row.get('NR.species_taxid', ''))  # Column E
            contig_length = int(row.get('contig_length', 0))  # Get length from CSV
            
            # For NT tax_id: Check if it matches any target and is NOT a known contaminant
            if nt_tax_id in target_tax_ids:
                # Get the taxon name if available, otherwise use an empty string
                nt_name = str(row.get('NT.species_name', ''))
                
                # Skip known contaminants (including Caudoviricetes)
                try:
                    if is_known_contaminant(nt_tax_id, nt_name):
                        contaminant_count += 1
                        context.log.debug(f"Filtered out contaminant: {nt_name} (tax_id: {nt_tax_id})")
                        continue
                except Exception as e:
                    context.log.warning(f"Error checking contaminant status for {nt_tax_id}: {str(e)}")
                
                matching_contigs[contig_name] = nt_tax_id
                contig_lengths[contig_name] = contig_length
                continue
                
            # For NR tax_id: Check if it matches any target and is NOT a known contaminant
            if nr_tax_id in target_tax_ids:
                # Get the taxon name if available, otherwise use an empty string
                nr_name = str(row.get('NR.species_name', ''))
                
                # Skip known contaminants (including Caudoviricetes)
                try:
                    if is_known_contaminant(nr_tax_id, nr_name):
                        contaminant_count += 1
                        context.log.debug(f"Filtered out contaminant: {nr_name} (tax_id: {nr_tax_id})")
                        continue
                except Exception as e:
                    context.log.warning(f"Error checking contaminant status for {nr_tax_id}: {str(e)}")
                
                matching_contigs[contig_name] = nr_tax_id
                contig_lengths[contig_name] = contig_length
        
        # Log contaminant filtering
        if contaminant_count > 0:
            context.log.info(f"Filtered out {contaminant_count} contigs that matched known contaminants")

        context.log.info(f"Found {len(matching_contigs)} contigs matching target tax_ids")
        
        if not matching_contigs:
            return []
        
        # Filter to keep only top N contigs by length for each tax_id
        filtered_contigs = filter_top_contigs_by_length(
            matching_contigs, contig_lengths, MAX_CONTIGS_PER_TAXID, context
        )
        
        context.log.info(f"After filtering by length: {len(filtered_contigs)} contigs (max {MAX_CONTIGS_PER_TAXID} per tax_id)")

        # Parse FASTA file (F3) and extract matching sequences
        filtered_sequences = []
        
        with open(fasta_file, 'r') as f:
            current_contig = None
            current_sequence = []
            
            for line in f:
                line = line.strip()
                if line.startswith('>'):
                    # Process previous contig if it was a match
                    if current_contig and current_contig in filtered_contigs:
                        filtered_sequences.append({
                            'sample_name': sample_name,
                            'contig_name': current_contig,
                            'tax_id': filtered_contigs[current_contig],
                            'sequence': ''.join(current_sequence)
                        })
                    
                    # Start new contig
                    current_contig = line[1:]  # Remove '>' prefix
                    current_sequence = []
                else:
                    current_sequence.append(line)
            
            # Process last contig
            if current_contig and current_contig in filtered_contigs:
                filtered_sequences.append({
                    'sample_name': sample_name,
                    'contig_name': current_contig,
                    'tax_id': filtered_contigs[current_contig],
                    'sequence': ''.join(current_sequence)
                })

        context.log.info(f"Extracted {len(filtered_sequences)} sequences from FASTA file")
        return filtered_sequences

    except Exception as e:
        context.log.error(f"Error processing sample {sample_name}: {str(e)}")
        raise e


def filter_top_contigs_by_length(
    matching_contigs: Dict[str, str], 
    contig_lengths: Dict[str, int], 
    max_contigs_per_taxid: int,
    context: AssetExecutionContext
) -> Dict[str, str]:
    """
    Filter contigs to keep only the top N longest contigs for each tax_id.
    
    Args:
        matching_contigs: Dictionary mapping contig_name -> tax_id
        contig_lengths: Dictionary mapping contig_name -> length
        max_contigs_per_taxid: Maximum number of contigs to keep per tax_id
        context: Dagster context for logging
        
    Returns:
        Filtered dictionary mapping contig_name -> tax_id
    """
    # Group contigs by tax_id
    tax_id_to_contigs = {}
    for contig_name, tax_id in matching_contigs.items():
        if tax_id not in tax_id_to_contigs:
            tax_id_to_contigs[tax_id] = []
        tax_id_to_contigs[tax_id].append(contig_name)
    
    # Filter each tax_id group
    filtered_contigs = {}
    total_filtered_out = 0
    
    for tax_id, contigs in tax_id_to_contigs.items():
        # Sort contigs by length (descending)
        contigs_with_lengths = [(contig, contig_lengths.get(contig, 0)) for contig in contigs]
        contigs_with_lengths.sort(key=lambda x: x[1], reverse=True)
        
        # Keep only top N contigs
        kept_contigs = contigs_with_lengths[:max_contigs_per_taxid]
        filtered_out_count = len(contigs_with_lengths) - len(kept_contigs)
        total_filtered_out += filtered_out_count
        
        # Add to filtered result
        for contig, length in kept_contigs:
            filtered_contigs[contig] = tax_id
        
        if filtered_out_count > 0:
            context.log.info(f"Tax_id {tax_id}: kept {len(kept_contigs)}/{len(contigs)} contigs (filtered {filtered_out_count} shorter contigs)")
    
    if total_filtered_out > 0:
        context.log.info(f"Total contigs filtered out by length: {total_filtered_out}")
    
    return filtered_contigs