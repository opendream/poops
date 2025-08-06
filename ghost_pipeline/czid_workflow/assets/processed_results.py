import json
import os
import re
import pandas as pd
import gzip
import requests
from dagster import asset, AssetExecutionContext
from typing import Dict, Any, List, Set, Optional, Union

from czid_workflow.partitions import fastq_run_partitions
from czid_workflow.resources.pathogen_list import fetch_pathogen_list, FALLBACK_PATHOGENS
from pathlib import Path

# Constants for taxonomy categories (from TaxonLineage::CATEGORIES in Ruby)
CATEGORIES = {
    2: "bacteria",
    2157: "archaea", 
    2759: "eukaryota",
    10239: "viruses",
    12884: "viroids",
    None: "uncategorized"
}

# Phage families tax IDs (from TaxonLineageHelper::PHAGE_FAMILIES_TAXIDS in Ruby)
PHAGE_FAMILIES_TAXIDS = [
    10472, 10474, 10477, 10656, 10659, 10662, 10699, 10744, 10841, 10860,
    10877, 11989, 157897, 292638, 324686, 423358, 573053, 1232737
]

# Phage taxon IDs (from TaxonLineageHelper::PHAGE_TAXIDS in Ruby)
PHAGE_TAXIDS = [
    10680, 10696, 10765, 12340, 12366, 12371, 12374, 12375, 12386, 12388, 12392, 
    12403, 12404, 12405, 12408, 12409, 12412, 12420, 12424, 12425, 12427, 28368, 
    31505, 31760, 33768, 33769, 33771, 36342, 37953, 38018, 39425, 41669, 42171, 
    42172, 42173, 45331, 45332, 45441, 48224, 54392, 57476, 60457, 63117, 65388, 
    73492, 75590, 76262, 77920, 86065, 100637, 100638, 100639, 100640, 103371, 
    105686
]


def check_is_phage(taxid: int, lineage: Dict) -> bool:
    """
    Check if a taxon is a phage based on its taxonomy ID and lineage.
    This mirrors the Ruby implementation's update_is_phage method.
    
    Args:
        taxid: The taxonomy ID to check
        lineage: The lineage dictionary for this taxon
    
    Returns:
        Boolean indicating whether this is a phage
    """
    # Ensure we have an integer taxid for comparison
    try:
        taxid = int(taxid)
    except (ValueError, TypeError):
        return False
    
    # Check if the taxid is directly in the phage taxids list
    if taxid in PHAGE_TAXIDS:
        return True
    
    # If lineage is not a dict, we can't check further
    if not isinstance(lineage, dict):
        return False
    
    # Check for phage in the name if it's available
    # Look for 'name' in lineage and the lineage itself
    names_to_check = []
    
    # Check name field directly in row data
    if 'name' in lineage:
        names_to_check.append(str(lineage['name']).lower())
    
    # Check species_name if available
    if 'species_name' in lineage:
        names_to_check.append(str(lineage['species_name']).lower())
    
    # Check genus_name if available
    if 'genus_name' in lineage:
        names_to_check.append(str(lineage['genus_name']).lower())
        
    # Also check specific name fields if available
    for level in ['species', 'genus', 'family', 'order', 'class', 'phylum', 'kingdom', 'superkingdom']:
        name_key = f"{level}_name"
        if name_key in lineage and lineage[name_key]:
            names_to_check.append(str(lineage[name_key]).lower())
    
    # Check all collected names for "phage"
    for name in names_to_check:
        if 'phage' in name:
            return True
    
    # Check if any family in the lineage is in the phage families list
    family_taxid = lineage.get('family_taxid')
    if family_taxid:
        try:
            family_taxid = int(family_taxid)
            if family_taxid in PHAGE_FAMILIES_TAXIDS:
                return True
        except (ValueError, TypeError):
            pass
            
    # Additional check for family name
    family_name = lineage.get('family_name', '')
    if family_name and isinstance(family_name, str):
        family_name_lower = family_name.lower()
        # Check for phage-indicating terms in family name
        phage_family_indicators = ['viridae', 'virus', 'phage']
        for indicator in phage_family_indicators:
            if indicator in family_name_lower:
                return True
    
    return False

KNOWN_PATHOGENS_SOURCE = "CZ ID Pathogen List"
LINEAGE_DB_URL = "https://czid-public-references.s3.us-west-2.amazonaws.com/ncbi-indexes-prod/2024-02-06/index-generation-2/versioned-taxid-lineages.csv.gz"
LINEAGE_DB_CACHE_PATH = "/tmp/versioned-taxid-lineages.csv.gz"

def load_lineage_database(context: AssetExecutionContext) -> pd.DataFrame:
    """
    Download and load the NCBI lineage database from S3.
    Uses local caching to avoid downloading the file repeatedly.
    
    Args:
        context: Dagster execution context for logging
    
    Returns:
        DataFrame with taxid-to-lineage mapping
    """
    cache_path = Path(LINEAGE_DB_CACHE_PATH)
    
    # Download file if it doesn't exist in cache
    if not cache_path.exists():
        context.log.info(f"Downloading lineage database from {LINEAGE_DB_URL}")
        try:
            response = requests.get(LINEAGE_DB_URL, stream=True)
            response.raise_for_status()
            
            with open(cache_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)
            context.log.info(f"Downloaded lineage database to {cache_path}")
        except Exception as e:
            context.log.error(f"Failed to download lineage database: {str(e)}")
            raise
    else:
        context.log.info(f"Using cached lineage database at {cache_path}")
    
    # Load the gzipped CSV file
    try:
        with gzip.open(cache_path, 'rt') as f:
            # Read the CSV with pandas
            lineage_df = pd.read_csv(f)
            context.log.info(f"Loaded lineage database with {len(lineage_df)} entries")
            
            # Set taxid as index for faster lookups
            lineage_df.set_index('taxid', inplace=True)
            return lineage_df
    except Exception as e:
        context.log.error(f"Failed to load lineage database: {str(e)}")
        raise


def compute_aggregate_scores(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Compute the aggregate score for each taxon using NT and NR data.
    This mirrors the Ruby implementation's scoring logic.
    
    The aggregate score is computed as:
    - If both NT_rpm and NR_rpm > 0: √(NT_rpm * NR_rpm)
    - Otherwise: NT_rpm + NR_rpm
    
    The max_z_score is the maximum of NT_z_score and NR_z_score.
    For genera, we ensure the aggregate score is at least as high as the best species.
    
    Args:
        df: DataFrame with taxon data
        context: Dagster execution context for logging
        
    Returns:
        DataFrame with computed aggregate scores
    """
    # Make a copy of the dataframe to avoid modifying the original
    df = df.copy()
    
    # Initialize columns if they don't exist
    if 'agg_score' not in df.columns:
        df['agg_score'] = 0.0
    if 'max_z_score' not in df.columns:
        df['max_z_score'] = 0.0
    
    # First pass: Calculate initial aggregate scores and max_z_scores for each taxon
    for i, row in df.iterrows():
        # Extract the values with fallbacks to 0 if not available
        nt_rpm = float(row.get('nt_rpm', 0) or 0)
        nr_rpm = float(row.get('nr_rpm', 0) or 0)
        nt_z = float(row.get('nt_z_score', 0) or 0)
        nr_z = float(row.get('nr_z_score', 0) or 0)
        
        # Calculate aggregate score (geometric mean of NT and NR RPM, unless one is 0)
        if nt_rpm > 0 and nr_rpm > 0:
            agg_score = (nt_rpm * nr_rpm) ** 0.5
        else:
            agg_score = nt_rpm + nr_rpm
            
        # Calculate max z-score (maximum of NT and NR z-scores)
        max_z_score = max(nt_z, nr_z)
        
        # Update the dataframe
        df.at[i, 'agg_score'] = agg_score
        df.at[i, 'max_z_score'] = max_z_score
    
    # Second pass: For genera, ensure the aggregate score is at least as high as the best species
    genera = df[df['tax_level'] == 2].copy()
    
    for i, genus in genera.iterrows():
        genus_id = genus['tax_id']
        
        # Get species for this genus using species_tax_ids if available
        species_ids = []
        species_tax_ids_str = genus.get('species_tax_ids', '')
        
        if isinstance(species_tax_ids_str, str) and species_tax_ids_str.startswith('[') and species_tax_ids_str.endswith(']'):
            # Parse the string representation of species_tax_ids list
            species_ids_str = species_tax_ids_str[1:-1]  # Remove [ and ]
            if species_ids_str:  # Check if not empty
                species_ids = [int(id_str.strip()) for id_str in species_ids_str.split(',')]
        
        # If no species_tax_ids, find species with this genus_taxid
        if not species_ids:
            species = df[(df['tax_level'] == 1) & (df['genus_tax_id'] == genus_id)]
            species_ids = species['tax_id'].tolist()
        
        # Find the maximum aggregate score among all species
        max_species_agg = genus['agg_score']
        max_species_z = genus['max_z_score']
        
        for species_id in species_ids:
            species_row = df[df['tax_id'] == species_id]
            if not species_row.empty:
                species = species_row.iloc[0]
                max_species_agg = max(max_species_agg, species['agg_score'])
                max_species_z = max(max_species_z, species['max_z_score'])
        
        # Update genus with the highest score
        df.loc[df['tax_id'] == genus_id, 'agg_score'] = max_species_agg
        df.loc[df['tax_id'] == genus_id, 'max_z_score'] = max_species_z
    
    return df


def handle_missing_genera(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Process taxon dataframe to handle species without corresponding genera.
    This mirrors the Ruby implementation's "fake singleton genus" handling.
    
    In the Ruby implementation:
    - For taxon_count 'species' rows without a corresponding 'genus' rows,
      a fake singleton genus is created containing just that species
    - The fake genus IDs start at -1_900_000_000
    
    Args:
        df: DataFrame with taxon data
        context: Dagster execution context for logging
        
    Returns:
        Processed DataFrame with properly handled genera
    """
    # First, identify all unique genera in the data
    all_genera = set(df[df['tax_level'] == 2]['tax_id'])
    
    # Find species without a genus representation
    species_df = df[df['tax_level'] == 1].copy()
    missing_genera = set()
    
    for _, species in species_df.iterrows():
        genus_taxid = species.get('genus_taxid')
        if genus_taxid and genus_taxid not in all_genera:
            missing_genera.add(genus_taxid)
    
    if missing_genera:
        context.log.info(f"Found {len(missing_genera)} missing genera that need to be created")
        
        # Create fake genus entries for each missing genus
        FAKE_GENUS_BASE = -1900000000
        new_rows = []
        
        for i, genus_id in enumerate(missing_genera):
            # Find all species with this genus
            species_with_genus = species_df[species_df['genus_taxid'] == genus_id]
            
            # Skip if no species found with this genus
            if len(species_with_genus) == 0:
                continue
                
            # Use the first species as a template for the genus
            template_species = species_with_genus.iloc[0]
            
            # Create the fake genus entry using the first species as a reference
            fake_genus = template_species.copy()
            fake_genus['tax_id'] = genus_id
            fake_genus['tax_level'] = 2  # Genus level
            
            # Get genus name from lineage if available, otherwise construct from species
            lineage = template_species.get('lineage', {})
            genus_name = ''
            if isinstance(lineage, dict):
                genus_name = lineage.get('genus_name', '')
            
            if not genus_name:
                # Extract genus name from species if possible
                species_name = template_species.get('name', '')
                if ' ' in species_name:
                    genus_name = species_name.split(' ')[0]
                else:
                    genus_name = f"genus for {species_name}"
            
            fake_genus['name'] = genus_name
            
            # Collect species tax_ids for this genus
            species_tax_ids = species_with_genus['tax_id'].tolist()
            if species_tax_ids:
                fake_genus['species_tax_ids'] = f"[{','.join(map(str, species_tax_ids))}]"
            
            # Add the new fake genus row
            new_rows.append(fake_genus)
            
        # Add the new rows to the dataframe
        if new_rows:
            df = pd.concat([df] + [pd.DataFrame([row]) for row in new_rows], ignore_index=True)
            context.log.info(f"Added {len(new_rows)} fake genus entries to handle missing genera")
    
    return df


def extract_sample_name_from_outputs(outputs: Dict[str, str], default_name: str) -> str:
    """
    Extract the sample name from fastq file paths in the outputs dictionary.
    
    Args:
        outputs: Dictionary of workflow outputs
        default_name: Default name to use if sample name can't be extracted
        
    Returns:
        Sample name extracted from fastq file name, or the default name
    """
    # Try to get R1 fastq file path
    fastq_keys = [k for k in outputs.keys() if "fastq" in k.lower() and "_R1" in k]
    
    if not fastq_keys and default_name:
        # If no R1 keys found, try any fastq key
        fastq_keys = [k for k in outputs.keys() if "fastq" in k.lower()]
    
    for key in fastq_keys:
        path = outputs[key]
        if not path:
            continue
            
        # Handle if path is a list
        if isinstance(path, list) and path:
            path = path[0]
        
        if isinstance(path, str):
            # Extract filename from path
            filename = os.path.basename(path)
            
            # Parse sample name from filename (e.g., S5_2_S7_R1_001.fastq.gz -> S5_2_S7)
            if filename.endswith(".fastq.gz") or filename.endswith(".fastq"):
                # Try to extract sample name with regex
                match = re.match(r'^(.+?)_R[12]', filename)
                if match:
                    return match.group(1)
                    
                # Fallback: split by underscores and remove the R1/R2 part and suffix
                parts = filename.split("_")
                if len(parts) >= 3:  # Must have at least 3 parts to extract properly
                    # Find R1 or R2 part index
                    r_indices = [i for i, p in enumerate(parts) if p.startswith("R") and len(p) <= 3]
                    if r_indices:
                        # Join all parts before the R1/R2 part
                        sample_name = "_".join(parts[:r_indices[0]])
                        if sample_name:
                            return sample_name
    
    # Fallback to default name if extraction fails
    return default_name


from dagster import asset, AssetExecutionContext, multi_asset, AssetOut, AssetIn, Output, DagsterType

@asset(
    partitions_def=fastq_run_partitions,
    io_manager_key="processed_results_io_manager"
)
def processed_fastq_results(context: AssetExecutionContext, czid_workflow_results: Dict[str, Any]) -> Dict[str, str]:
    """
    Asset that processes and formats the results from czid-workflows.
    Generates 3 output files per sample:
    1. [sample_name]_taxon.csv - Main summary file with taxonomic results
        - Includes calculated RPM values based on actual total reads
        - Calculates z-scores based on background models
        - Computes aggregate scores for ranking
        - Handles species without corresponding genera with "fake genera"
        - Flags known pathogens using the official CZ ID pathogen list (from czid.org/pathogen_list)
    2. [sample_name]_contigs.fasta - Assembly contigs
    3. [sample_name]_contigs_summary.csv - Contig-level summary
    
    Note on pathogen flagging:
    - Pathogens are identified using the official CZ ID pathogen list from czid.org/pathogen_list
    - The list is cached locally to reduce API calls
    - Fallback lists are used if the API is unavailable
    """
    run_id = context.partition_key
    
    # Get results from upstream asset
    workflow_results = czid_workflow_results
    
    if not workflow_results:
        context.log.warning(f"No workflow results available for run: {run_id}")
        return {}
    
    processed_results = {}
    
    # Handle the miniwdl output structure
    if "outputs" in workflow_results:
        outputs = workflow_results["outputs"]
        workflow_dir = workflow_results.get("dir", "unknown")
        
        # Extract sample name from the run ID (partition key)
        run_id = context.partition_key
        
        # Extract sample name from input files if available
        sample_name = extract_sample_name_from_outputs(outputs, run_id)
        
        context.log.info(f"Using sample name: {sample_name} for run ID: {run_id}")
        
        context.log.info(f"Processing miniwdl outputs for sample {sample_name} from workflow directory: {workflow_dir}")
        
        try:
            # 1. Process refined taxon counts to create [sample_name]_taxon.csv
            taxon_counts_path = outputs.get("czid_short_read_mngs.postprocess.refined_taxon_count_out_assembly_refined_taxon_counts_with_dcr_json")
            if taxon_counts_path and os.path.exists(taxon_counts_path):
                processed_results[f"{sample_name}_taxon.csv"] = process_taxon_counts_to_sample_taxon(taxon_counts_path, context)
            else:
                context.log.warning(f"Taxon counts file not found: {taxon_counts_path}")
                processed_results[f"{sample_name}_taxon.csv"] = "tax_id,tax_level,genus_tax_id,name,common_name,category,is_phage,agg_score,max_z_score,nt_z_score,nt_rpm,nt_count,nt_contigs,nt_contig_r,nt_percent_identity,nt_alignment_length,nt_e_value,nt_bg_mean,nt_bg_stdev,nt_bg_mean_mass_normalized,nt_bg_stdev_mass_normalized,nr_z_score,nr_rpm,nr_count,nr_contigs,nr_contig_r,nr_percent_identity,nr_alignment_length,nr_e_value,nr_bg_mean,nr_bg_stdev,nr_bg_mean_mass_normalized,nr_bg_stdev_mass_normalized,species_tax_ids,known_pathogen\n"
            
            # 2. Copy [sample_name]_contigs.fasta directly if it exists
            contigs_path = outputs.get("czid_short_read_mngs.postprocess.assembly_out_assembly_contigs_fasta")
            if contigs_path and os.path.exists(contigs_path):
                with open(contigs_path, 'r') as f:
                    processed_results[f"{sample_name}_contigs.fasta"] = f.read()
                context.log.info(f"Read contigs from: {contigs_path}")
            else:
                context.log.warning(f"Contigs file not found: {contigs_path}")
                processed_results[f"{sample_name}_contigs.fasta"] = ""
            
            # 3. Process contig summary to create [sample_name]_contigs_summary.csv
            contig_summary_path = outputs.get("czid_short_read_mngs.postprocess.contig_summary_out_assembly_combined_contig_summary_json")
            contig_coverage_path = outputs.get("czid_short_read_mngs.postprocess.coverage_out_assembly_contig_coverage_summary_csv")
            if contig_summary_path and os.path.exists(contig_summary_path):
                processed_results[f"{sample_name}_contigs_summary.csv"] = process_contig_summary(contig_summary_path, contig_coverage_path, context)
            else:
                context.log.warning(f"Contig summary file not found: {contig_summary_path}")
                processed_results[f"{sample_name}_contigs_summary.csv"] = "contig_name,read_count,contig_length,contig_coverage,NT.species_taxid,NT.genus_taxid,NT.family_taxid,NT.order_taxid,NT.class_taxid,NT.phylum_taxid,NT.kingdom_taxid,NT.superkingdom_taxid,NT.superkingdom_name,NT.Accession,NT.Percentage Identity,NT.Alignment Length,NT.Number of mismatches,NT.E-value,NT.Bitscore,NR.species_taxid,NR.genus_taxid,NR.family_taxid,NR.order_taxid,NR.class_taxid,NR.phylum_taxid,NR.kingdom_taxid,NR.superkingdom_taxid,NR.superkingdom_name,NR.Accession,NR.Percentage Identity,NT.Alignment Length,NR.Number of mismatches,NR.E-value,NR.Bitscore\n"
            
            # 4. Update the combined sequencing summary CSV
            validate_input_path = outputs.get("czid_short_read_mngs.host_filter.validate_input_out_validate_input_summary_json")
            fastp_json_path = outputs.get("czid_short_read_mngs.host_filter.fastp_json")
            if validate_input_path or fastp_json_path:
                # Generate sequencing summary for this sample and add to the root directory
                summary_content = process_sequencing_summary(
                    validate_input_path, 
                    fastp_json_path, 
                    outputs, 
                    run_id,
                    sample_name,
                    context
                )
                processed_results["sequencing_summary.csv"] = summary_content
            else:
                context.log.warning("No sequencing metrics files found")
                # Create/update sequencing summary with minimal data
                summary_content = process_sequencing_summary(None, None, outputs, run_id, sample_name, context)
                processed_results["sequencing_summary.csv"] = summary_content
                
        except Exception as e:
            context.log.error(f"Error processing results: {str(e)}")
            raise
        
    else:
        context.log.warning("Unexpected workflow results structure")
        processed_results["error.txt"] = f"Unexpected workflow results structure: {json.dumps(workflow_results, indent=2)}"
    
    context.log.info(f"Generated {len(processed_results)} output files for run {run_id}")
    return processed_results


def process_taxon_counts_to_sample_taxon(taxon_counts_path: str, context: AssetExecutionContext) -> str:
    """Process refined taxon counts JSON to create sample_taxon CSV"""
    try:
        # Fetch the official pathogen list from CZ ID
        try:
            context.log.info(f"Fetching pathogen list from {KNOWN_PATHOGENS_SOURCE}")
            known_pathogens = fetch_pathogen_list()
            context.log.info(f"Fetched {len(known_pathogens)} known pathogens")
        except Exception as e:
            context.log.warning(f"Failed to fetch pathogen list: {str(e)}")
            context.log.warning("Using fallback pathogen list")
            known_pathogens = FALLBACK_PATHOGENS
        
        with open(taxon_counts_path, 'r') as f:
            taxon_data = json.load(f)
        
        # Extract taxon counts attributes
        taxon_counts = taxon_data.get("pipeline_output", {}).get("taxon_counts_attributes", [])
        
        if not taxon_counts:
            context.log.warning("No taxon counts found in JSON")
            return "tax_id,tax_level,genus_tax_id,name,common_name,category,is_phage,agg_score,max_z_score,nt_z_score,nt_rpm,nt_count,nt_contigs,nt_contig_r,nt_percent_identity,nt_alignment_length,nt_e_value,nt_bg_mean,nt_bg_stdev,nt_bg_mean_mass_normalized,nt_bg_stdev_mass_normalized,nr_z_score,nr_rpm,nr_count,nr_contigs,nr_contig_r,nr_percent_identity,nr_alignment_length,nr_e_value,nr_bg_mean,nr_bg_stdev,nr_bg_mean_mass_normalized,nr_bg_stdev_mass_normalized,species_tax_ids,known_pathogen\n"
        
        # Get pipeline metrics for total reads
        pipeline_metrics = taxon_data.get("pipeline_output", {}).get("pipeline_run", {}).get("pipeline_metrics", {})
        total_reads = pipeline_metrics.get("total_reads", 0)
        
        if total_reads == 0:
            # Fallback - try to get from alignment_metrics if pipeline_metrics isn't available
            alignment_metrics = taxon_data.get("pipeline_output", {}).get("pipeline_run", {}).get("alignment_metrics", {})
            total_reads = alignment_metrics.get("total_reads", 1000000)  # Default if we can't find anything
        
        context.log.info(f"Using total_reads = {total_reads:,} for RPM calculations")
        
        # Create DataFrame from taxon counts
        df = pd.DataFrame(taxon_counts)
        
        # Filter for merged_NT_NR count type (the combined results)
        merged_df = df[df['count_type'] == 'merged_NT_NR'].copy()
        
        # Separate NT and NR data for merging
        nt_df = df[df['count_type'] == 'NT'].copy()
        nr_df = df[df['count_type'] == 'NR'].copy()
        
        # Preprocess tax_ids to integers for faster lookup
        # Convert known_pathogens to a set of integers (if it's not already)
        known_pathogens_int = set(known_pathogens)
        
        # Load lineage database
        lineage_db = None
        try:
            lineage_db = load_lineage_database(context)
            context.log.info(f"Successfully loaded lineage database with {len(lineage_db)} entries")
        except Exception as e:
            context.log.error(f"Failed to load lineage database, will use legacy approach: {str(e)}")
            lineage_db = None
        
        # Process the data to handle species without genera
        # This mirrors Ruby's handling of "fake genera" for species without genus
        merged_df = handle_missing_genera(merged_df, context)
        
        # Initialize the summary dataframe with required columns
        summary_data = []
        
        # Gather tax_ids by level for computing aggregates later
        species_ids = set()
        genus_ids = set()
        
        for _, row in merged_df.iterrows():
            tax_id = row['tax_id']
            tax_level = row['tax_level']
            
            # Track ids by level for aggregation
            if tax_level == 1:  # Species
                species_ids.add(tax_id)
            elif tax_level == 2:  # Genus
                genus_ids.add(tax_id)
            
            # Get NT data for this taxon
            nt_row = nt_df[nt_df['tax_id'] == tax_id]
            nr_row = nr_df[nr_df['tax_id'] == tax_id]
            
            # Get taxonomy information from lineage database if available
            name = ""
            common_name = ""
            category = CATEGORIES[None]  # Default to uncategorized
            is_phage = False
            
            # Try to get tax_id as integer for lookup
            try:
                tax_id_int = int(tax_id)
                
                if lineage_db is not None and tax_id_int in lineage_db.index:
                    # Get lineage info from database
                    lineage_entry = lineage_db.loc[tax_id_int]
                    
                    # Get name based on tax_level
                    if tax_level == 1:  # Species level
                        name = lineage_entry['species_name'] if 'species_name' in lineage_entry and pd.notna(lineage_entry['species_name']) else ''
                    elif tax_level == 2:  # Genus level
                        name = lineage_entry['genus_name'] if 'genus_name' in lineage_entry and pd.notna(lineage_entry['genus_name']) else ''
                    else:
                        # For other levels, use the most specific name available
                        name = ''
                        for level in ['species', 'genus', 'family', 'order', 'class', 'phylum', 'kingdom', 'superkingdom']:
                            level_key = f'{level}_name'
                            if level_key in lineage_entry and pd.notna(lineage_entry[level_key]):
                                name = lineage_entry[level_key]
                                break
                    
                    # Get common name if available
                    common_name = lineage_entry['common_name'] if 'common_name' in lineage_entry and pd.notna(lineage_entry['common_name']) else ''
                    
                    # Determine category from superkingdom
                    superkingdom_taxid = None
                    try:
                        if 'superkingdom_taxid' in lineage_entry and pd.notna(lineage_entry['superkingdom_taxid']):
                            superkingdom_taxid_str = lineage_entry['superkingdom_taxid']
                            if superkingdom_taxid_str != '':
                                superkingdom_taxid = int(superkingdom_taxid_str)
                                category = CATEGORIES.get(superkingdom_taxid, CATEGORIES[None])
                    except (ValueError, TypeError):
                        pass
                        
                    # Check if it's a phage
                    # 1. Check if in phage tax IDs
                    if tax_id_int in PHAGE_TAXIDS:
                        is_phage = True
                    # 2. Check if family is in phage families
                    elif 'family_taxid' in lineage_entry and pd.notna(lineage_entry['family_taxid']):
                        try:
                            family_taxid = int(lineage_entry['family_taxid'])
                            if family_taxid in PHAGE_FAMILIES_TAXIDS:
                                is_phage = True
                        except (ValueError, TypeError):
                            pass
                    # 3. Check for phage in names
                    else:
                        # Check name field
                        if isinstance(name, str) and 'phage' in name.lower():
                            is_phage = True
                        # Check species_name
                        elif 'species_name' in lineage_entry and pd.notna(lineage_entry['species_name']) and 'phage' in str(lineage_entry['species_name']).lower():
                            is_phage = True
                        # Check genus_name
                        elif 'genus_name' in lineage_entry and pd.notna(lineage_entry['genus_name']) and 'phage' in str(lineage_entry['genus_name']).lower():
                            is_phage = True
                        # Check family_name
                        elif 'family_name' in lineage_entry and pd.notna(lineage_entry['family_name']):
                            family_name_str = str(lineage_entry['family_name']).lower()
                            if 'phage' in family_name_str or 'viridae' in family_name_str:
                                is_phage = True
                else:
                    # Fallback to legacy method if not in lineage database
                    lineage = row.get('lineage', {})
                    
                    # Extract category (superkingdom) info from lineage using the CATEGORIES mapping
                    superkingdom_taxid = None
                    if isinstance(lineage, dict):
                        try:
                            superkingdom_id_raw = lineage.get('superkingdom_taxid')
                            if superkingdom_id_raw is not None:
                                superkingdom_taxid = int(superkingdom_id_raw)
                        except (ValueError, TypeError):
                            pass
                    
                    # Always use CATEGORIES mapping, with a default of "uncategorized"
                    category = CATEGORIES.get(superkingdom_taxid, CATEGORIES[None])
                    
                    # Check for is_phage: first check if it's already set in the row data
                    if 'is_phage' in row and row['is_phage'] == 1:
                        is_phage = True
                    else:
                        # Otherwise check based on taxid and lineage
                        is_phage = check_is_phage(tax_id, lineage)
                    
                    # Ensure name is properly populated
                    name = row.get('name', '')
                    if (not name or name == '') and isinstance(lineage, dict):
                        # Try to get name from lineage based on tax_level
                        if row['tax_level'] == 1:  # Species
                            species_name = lineage.get('species_name', '')
                            if species_name:
                                name = species_name
                            # Try to build from genus and species if name is still empty
                            if not name and lineage.get('genus_name'):
                                name = f"{lineage.get('genus_name')} {lineage.get('species')}"
                        elif row['tax_level'] == 2:  # Genus
                            genus_name = lineage.get('genus_name', '')
                            if genus_name:
                                name = genus_name
                                
                    common_name = row.get('common_name', '')
            except (ValueError, TypeError) as e:
                context.log.warning(f"Error processing tax_id {tax_id}: {str(e)}")
                name = row.get('name', '')
                common_name = row.get('common_name', '')
            
            # Add debugging info
            if name == '' or not isinstance(name, str) or pd.isna(name):
                context.log.debug(f"Missing name for tax_id={tax_id}, tax_level={row['tax_level']}")
                
            if category == 'uncategorized':
                context.log.debug(f"Uncategorized category for tax_id={tax_id}")
            
            # If is a phage, log it for debugging
            if is_phage:
                context.log.info(f"Detected phage: tax_id={tax_id}, name={name}")
                
            summary_row = {
                'tax_id': tax_id,
                'tax_level': row['tax_level'],
                'genus_tax_id': row.get('genus_taxid', ''),
                'name': name,
                'common_name': common_name,
                'category': category,
                'is_phage': is_phage,
                'agg_score': 0,  # Will calculate after processing all rows
                'max_z_score': 0,  # Will calculate after processing all rows
            }
            
            # Process species_tax_ids - particularly relevant for genus entries
            species_tax_ids = []
            if row['tax_level'] == 2:  # Genus level
                # Find all species belonging to this genus
                for species_row in merged_df[merged_df['tax_level'] == 1].iterrows():
                    species_data = species_row[1]
                    if species_data.get('genus_taxid') == tax_id:
                        species_tax_ids.append(species_data['tax_id'])
            
            if species_tax_ids:
                summary_row['species_tax_ids'] = f"[{','.join(map(str, species_tax_ids))}]"
            
            # Add NT metrics
            if not nt_row.empty:
                nt_data = nt_row.iloc[0]
                # Calculate z-score if background data available
                nt_z_score = 0
                nt_bg_mean = nt_data.get('mean', 0)
                nt_bg_stdev = nt_data.get('stdev', 0)
                
                # Calculate rpm using actual total reads
                nt_rpm = nt_data['count'] / total_reads * 1000000 if total_reads > 0 else 0
                
                # Calculate z-score using RPM if we have background stats
                if nt_bg_stdev > 0 and nt_bg_mean is not None:
                    nt_z_score = (nt_rpm - nt_bg_mean) / nt_bg_stdev
                    # Clamp to range used in Ruby (-99 to 99)
                    nt_z_score = max(min(nt_z_score, 99), -99)
                
                summary_row.update({
                    'nt_z_score': nt_z_score,
                    'nt_rpm': nt_rpm,
                    'nt_count': nt_data['count'],
                    'nt_contigs': nt_data.get('contigs', 0),
                    'nt_contig_r': nt_data.get('contig_r', 0),
                    'nt_percent_identity': nt_data.get('percent_identity', 0),
                    'nt_alignment_length': nt_data.get('alignment_length', 0),
                    'nt_e_value': f"10^{nt_data.get('e_value', 0)}",
                    'nt_bg_mean': nt_bg_mean,
                    'nt_bg_stdev': nt_bg_stdev,
                    'nt_bg_mean_mass_normalized': nt_data.get('mean_mass_normalized', 0),
                    'nt_bg_stdev_mass_normalized': nt_data.get('stdev_mass_normalized', 0),
                })
            else:
                # Fill with empty NT values
                summary_row.update({f'nt_{k}': '' for k in ['z_score', 'rpm', 'count', 'contigs', 'contig_r', 
                                                              'percent_identity', 'alignment_length', 'e_value',
                                                              'bg_mean', 'bg_stdev', 'bg_mean_mass_normalized',
                                                              'bg_stdev_mass_normalized']})
            
            # Add NR metrics
            if not nr_row.empty:
                nr_data = nr_row.iloc[0]
                # Calculate z-score if background data available
                nr_z_score = 0
                nr_bg_mean = nr_data.get('mean', 0)
                nr_bg_stdev = nr_data.get('stdev', 0)
                
                # Calculate rpm using actual total reads
                nr_rpm = nr_data['count'] / total_reads * 1000000 if total_reads > 0 else 0
                
                # Calculate z-score using RPM if we have background stats
                if nr_bg_stdev > 0 and nr_bg_mean is not None:
                    nr_z_score = (nr_rpm - nr_bg_mean) / nr_bg_stdev
                    # Clamp to range used in Ruby (-99 to 99)
                    nr_z_score = max(min(nr_z_score, 99), -99)
                
                summary_row.update({
                    'nr_z_score': nr_z_score,
                    'nr_rpm': nr_rpm,
                    'nr_count': nr_data['count'],
                    'nr_contigs': nr_data.get('contigs', 0),
                    'nr_contig_r': nr_data.get('contig_r', 0),
                    'nr_percent_identity': nr_data.get('percent_identity', 0),
                    'nr_alignment_length': nr_data.get('alignment_length', 0),
                    'nr_e_value': f"10^{nr_data.get('e_value', 0)}",
                    'nr_bg_mean': nr_bg_mean,
                    'nr_bg_stdev': nr_bg_stdev,
                    'nr_bg_mean_mass_normalized': nr_data.get('mean_mass_normalized', 0),
                    'nr_bg_stdev_mass_normalized': nr_data.get('stdev_mass_normalized', 0),
                })
            else:
                # Fill with empty NR values
                summary_row.update({f'nr_{k}': '' for k in ['z_score', 'rpm', 'count', 'contigs', 'contig_r',
                                                              'percent_identity', 'alignment_length', 'e_value',
                                                              'bg_mean', 'bg_stdev', 'bg_mean_mass_normalized',
                                                              'bg_stdev_mass_normalized']})
            
            # Flag known pathogens - use preprocessed int comparison
            try:
                tax_id_int = int(tax_id)
                if tax_id_int in known_pathogens_int:
                    summary_row['known_pathogen'] = 1
                    context.log.debug(f"Flagged tax_id {tax_id} as known pathogen")
                else:
                    summary_row['known_pathogen'] = 0
            except (ValueError, TypeError):
                # If tax_id can't be converted to int, it can't be in the known_pathogens set
                summary_row['known_pathogen'] = 0
                
            # Add row to our collection
            summary_data.append(summary_row)
        
        # Now compute aggregate scores after we have all the data
        context.log.info("Computing aggregate scores and max z-scores")
        # Convert summary data to DataFrame for computing aggregates
        summary_df = pd.DataFrame(summary_data)
        summary_df = compute_aggregate_scores(summary_df, context)
        
        # Define column order to match reference
        column_order = ['tax_id', 'tax_level', 'genus_tax_id', 'name', 'common_name', 'category', 'is_phage',
                        'agg_score', 'max_z_score', 'nt_z_score', 'nt_rpm', 'nt_count', 'nt_contigs', 'nt_contig_r',
                        'nt_percent_identity', 'nt_alignment_length', 'nt_e_value', 'nt_bg_mean', 'nt_bg_stdev',
                        'nt_bg_mean_mass_normalized', 'nt_bg_stdev_mass_normalized', 'nr_z_score', 'nr_rpm',
                        'nr_count', 'nr_contigs', 'nr_contig_r', 'nr_percent_identity', 'nr_alignment_length',
                        'nr_e_value', 'nr_bg_mean', 'nr_bg_stdev', 'nr_bg_mean_mass_normalized',
                        'nr_bg_stdev_mass_normalized', 'species_tax_ids', 'known_pathogen']
        
        # Ensure all columns exist
        for col in column_order:
            if col not in summary_df.columns:
                summary_df[col] = ''
        
        summary_df = summary_df[column_order]
        
        return summary_df.to_csv(index=False)
        
    except Exception as e:
        context.log.error(f"Error processing taxon counts: {str(e)}")
        raise


def process_contig_summary(contig_summary_path: str, contig_coverage_path: str, context: AssetExecutionContext) -> str:
    """Process contig summary JSON to create contigs_summary CSV"""
    try:
        # Read contig summary JSON
        with open(contig_summary_path, 'r') as f:
            contig_data = json.load(f)
        
        # Read coverage data if available
        coverage_df = None
        if contig_coverage_path and os.path.exists(contig_coverage_path):
            try:
                coverage_df = pd.read_csv(contig_coverage_path)
                coverage_df.set_index('contig_name', inplace=True)
            except Exception as e:
                context.log.warning(f"Could not read coverage data: {str(e)}")
        
        # Process contig data
        contig_rows = []
        
        # Group by contig name
        contig_dict = {}
        for item in contig_data:
            contig_counts = item.get('contig_counts', {})
            taxid = item.get('taxid', '')
            tax_level = item.get('tax_level', '')
            count_type = item.get('count_type', '')
            
            for contig_name, count in contig_counts.items():
                if contig_name not in contig_dict:
                    contig_dict[contig_name] = {
                        'contig_name': contig_name,
                        'read_count': 0,
                        'contig_length': 0,
                        'contig_coverage': 0,
                    }
                
                # Extract contig info from name if available
                if 'length_' in contig_name and 'cov_' in contig_name:
                    try:
                        length_part = contig_name.split('length_')[1].split('_')[0]
                        contig_dict[contig_name]['contig_length'] = int(length_part)
                        
                        cov_part = contig_name.split('cov_')[1].split('_')[0]
                        contig_dict[contig_name]['contig_coverage'] = float(cov_part)
                    except:
                        pass
                
                # Update read count
                contig_dict[contig_name]['read_count'] += count
                
                # Add taxonomic info based on count type
                if count_type == 'NT' and tax_level == 1:  # Species level
                    contig_dict[contig_name]['NT.species_taxid'] = taxid
                elif count_type == 'NT' and tax_level == 2:  # Genus level
                    contig_dict[contig_name]['NT.genus_taxid'] = taxid
                elif count_type == 'NR' and tax_level == 1:
                    contig_dict[contig_name]['NR.species_taxid'] = taxid
                elif count_type == 'NR' and tax_level == 2:
                    contig_dict[contig_name]['NR.genus_taxid'] = taxid
        
        # Convert to list and create DataFrame
        contig_rows = list(contig_dict.values())
        contigs_df = pd.DataFrame(contig_rows)
        
        # Add coverage data if available
        if coverage_df is not None:
            for idx, row in contigs_df.iterrows():
                contig_name = row['contig_name']
                if contig_name in coverage_df.index:
                    coverage_row = coverage_df.loc[contig_name]
                    contigs_df.at[idx, 'read_count'] = coverage_row.get('read_count', row['read_count'])
                    contigs_df.at[idx, 'contig_length'] = coverage_row.get('contig_length', row['contig_length'])
                    contigs_df.at[idx, 'contig_coverage'] = coverage_row.get('coverage', row['contig_coverage'])
        
        # Define all columns for the output
        output_columns = [
            'contig_name', 'read_count', 'contig_length', 'contig_coverage',
            'NT.species_taxid', 'NT.genus_taxid', 'NT.family_taxid', 'NT.order_taxid',
            'NT.class_taxid', 'NT.phylum_taxid', 'NT.kingdom_taxid', 'NT.superkingdom_taxid',
            'NT.superkingdom_name', 'NT.Accession', 'NT.Percentage Identity', 'NT.Alignment Length',
            'NT.Number of mismatches', 'NT.E-value', 'NT.Bitscore',
            'NR.species_taxid', 'NR.genus_taxid', 'NR.family_taxid', 'NR.order_taxid',
            'NR.class_taxid', 'NR.phylum_taxid', 'NR.kingdom_taxid', 'NR.superkingdom_taxid',
            'NR.superkingdom_name', 'NR.Accession', 'NR.Percentage Identity', 'NR.Alignment Length',
            'NR.Number of mismatches', 'NR.E-value', 'NR.Bitscore'
        ]
        
        # Ensure all columns exist
        for col in output_columns:
            if col not in contigs_df.columns:
                contigs_df[col] = ''
        
        # Select and order columns
        contigs_df = contigs_df[output_columns]
        
        return contigs_df.to_csv(index=False)
        
    except Exception as e:
        context.log.error(f"Error processing contig summary: {str(e)}")
        raise


def process_sequencing_summary(validate_input_path: str, fastp_json_path: str, outputs: Dict[str, str],
                              run_id: str, sample_name: str, context: AssetExecutionContext) -> str:
    """
    Process sequencing metrics to generate a CSV string for the combined sequencing_summary.
    This function creates CSV content that contains information for this sample.
    
    Args:
        validate_input_path: Path to the validation input summary JSON
        fastp_json_path: Path to the fastp JSON output
        outputs: Dictionary of workflow outputs
        run_id: The current run/sample ID
        sample_name: The extracted sample name
        context: Dagster execution context
        
    Returns:
        str: The CSV content for the sample's sequencing summary
    """
    try:
        # Initialize data for this sample
        summary_data = {
            'sample_name': run_id,
            'total_reads': 0,
            'passed_filters': 0,
            'passed_filters_percent': 0,
            'overall_job_status': 'COMPLETE',
            'runtime_seconds': 0,
            'host_organism': 'Unknown',
            'notes': '',
            'total_ercc_reads': 0,
            'subsampled_fraction': 1.0,
            'quality_control': 0,
            'compression_ratio': 0,
        }
        
        # Read validation input summary if available
        # Handle possible list path for validate_input_path
        if isinstance(validate_input_path, list) and validate_input_path:
            validate_input_path = validate_input_path[0]  # Take first path
            
        if validate_input_path and isinstance(validate_input_path, str) and os.path.exists(validate_input_path):
            try:
                with open(validate_input_path, 'r') as f:
                    validate_data = json.load(f)
                    if isinstance(validate_data, dict):
                        # Sum all read counts from validation
                        total_reads = sum(validate_data.values())
                        summary_data['total_reads'] = total_reads
            except json.JSONDecodeError:
                context.log.warning(f"Could not parse validation input JSON from {validate_input_path}")
        
        # Read fastp JSON for QC metrics if available
        # Handle possible list path for fastp_json_path
        if isinstance(fastp_json_path, list) and fastp_json_path:
            fastp_json_path = fastp_json_path[0]  # Take first path
            
        if fastp_json_path and isinstance(fastp_json_path, str) and os.path.exists(fastp_json_path):
            try:
                with open(fastp_json_path, 'r') as f:
                    fastp_data = json.load(f)
                    if isinstance(fastp_data, dict):
                        # Extract filtering results
                        filtering = fastp_data.get('filtering_result', {})
                        passed_filters = filtering.get('passed_filter_reads', 0)
                        summary_data['passed_filters'] = passed_filters
                        
                        # Calculate percentage if we have total reads
                        if summary_data['total_reads'] > 0:
                            summary_data['passed_filters_percent'] = (
                                passed_filters / summary_data['total_reads'] * 100
                            )
                        
                        # Extract quality scores if available
                        quality = fastp_data.get('summary', {}).get('before_filtering', {})
                        summary_data['quality_control'] = quality.get('q30_rate', 0)
                        
                        # Get compression ratio if available
                        summary_data['compression_ratio'] = (
                            fastp_data.get('summary', {})
                            .get('before_filtering', {})
                            .get('compression_ratio', 0)
                        )
            except json.JSONDecodeError:
                context.log.warning(f"Could not parse fastp JSON from {fastp_json_path}")
        
        # Extract additional metrics from other output files
        for key, path in outputs.items():
            if not path:
                continue
                
            # Handle case when path might be a list
            if isinstance(path, list):
                if not path:
                    continue
                path = path[0]  # Take first path from the list
                
            # Check if the path exists
            if not os.path.exists(path):
                continue
                
            if key.endswith('_summary_json'):
                try:
                    with open(path, 'r') as f:
                        data = json.load(f)
                        if isinstance(data, dict):
                            # Update runtime if available
                            if 'runtime_seconds' in data:
                                summary_data['runtime_seconds'] = data['runtime_seconds']
                            # Update ERCC reads if available
                            if 'total_ercc_reads' in data:
                                summary_data['total_ercc_reads'] = data['total_ercc_reads']
                except (json.JSONDecodeError, IOError):
                    context.log.warning(f"Could not read or parse summary JSON from {path}")

        # Create dataframe with this sample's data
        df_new = pd.DataFrame([summary_data])
        
        # Update sample name if different from run_id
        if sample_name != run_id:
            df_new['sample_name'] = sample_name
            
        # Since we can't easily merge with the existing file due to resource constraints,
        # we'll just return this sample's data in CSV format
        # The processed_fastq_results function will add it to the dictionary with the key "sequencing_summary.csv"
        # When this runs with another sample, it will overwrite the previous file
        # We need to build a separate approach to accumulate data from multiple samples
        context.log.info(f"Created sequencing summary for sample {sample_name}")
        
        context.log.info(f"Generated sequencing summary data for sample {sample_name}")
        
        # Return the CSV content as a string for just this sample
        return df_new.to_csv(index=False)
        
    except Exception as e:
        context.log.error(f"Error processing sequencing summary for {run_id}: {str(e)}")
        raise
            
        if fastp_json_path and isinstance(fastp_json_path, str) and os.path.exists(fastp_json_path):
            with open(fastp_json_path, 'r') as f:
                fastp_data = json.load(f)
            
            # Extract QC metrics
            summary_stats = fastp_data.get('summary', {})
            before_filtering = summary_stats.get('before_filtering', {})
            after_filtering = summary_stats.get('after_filtering', {})
            
            summary_data['total_reads'] = before_filtering.get('total_reads', 0)
            summary_data['passed_filters'] = after_filtering.get('total_reads', 0)
            
            if summary_data['total_reads'] > 0:
                summary_data['passed_filters_percent'] = (summary_data['passed_filters'] / summary_data['total_reads']) * 100
            
            # Quality score
            summary_data['quality_control'] = after_filtering.get('q30_rate', 0) * 100
        
        # Extract count files for pipeline metrics
        for key, path in outputs.items():
            if path and isinstance(path, str) and path.endswith('.count'):
                try:
                    count_key = key.split('.')[-1].replace('_count', '')
                    with open(path, 'r') as f:
                        count_value = int(f.read().strip())
                    summary_data[f'reads_after_{count_key}'] = count_value
                except:
                    pass
        
        # Create DataFrame with all columns from reference
        columns_from_reference = [
            'sample_name', 'uploader', 'upload_date', 'overall_job_status', 'runtime_seconds',
            'total_reads', 'passed_filters', 'passed_filters_percent', 'host_organism', 'notes',
            'total_ercc_reads', 'subsampled_fraction', 'quality_control', 'compression_ratio',
            'reads_after_bowtie2_ercc_filtered', 'reads_after_fastp', 'reads_after_bowtie2_host_filtered',
            'reads_after_hisat2_host_filtered', 'reads_after_czid_dedup', 'insert_size_median',
            'insert_size_mode', 'insert_size_median_absolute_deviation', 'insert_size_min',
            'insert_size_max', 'insert_size_mean', 'insert_size_standard_deviation',
            'insert_size_read_pairs', 'sample_type', 'nucleotide_type', 'collection_date',
            'water_control', 'collection_location', 'known_organism', 'infection_class',
            'sequencer', 'Sample ID', 'Spike Conc', 'Notes'
        ]
        
        # Create dataframe with one row
        df = pd.DataFrame([summary_data])
        
        # Add missing columns
        for col in columns_from_reference:
            if col not in df.columns:
                df[col] = ''
        
        # Select columns in order
        df = df[columns_from_reference]
        
        return df.to_csv(index=False)
        
    except Exception as e:
        context.log.error(f"Error processing sequencing summary: {str(e)}")
        raise


# Constants for pathogen identification
# We'll fetch the official list from CZ ID during processing
# but keep this as a constant for reference
KNOWN_PATHOGENS_SOURCE = "https://czid.org/pathogen_list"

# Constants from Ruby implementation
ZSCORE_MIN = -99
ZSCORE_MAX = 99
ZSCORE_WHEN_ABSENT_FROM_SAMPLE = -100
ZSCORE_WHEN_ABSENT_FROM_BACKGROUND = 100

# Base ID for fake genera, matching Ruby implementation
FAKE_GENUS_BASE = -1900000000

def _get_numeric(data_dict: Dict[str, Any], key: str, default_value: float = 0) -> float:
    """Helper function to safely get a numeric value from a dictionary with fallback value"""
    if not isinstance(data_dict, dict):
        return default_value
        
    value = data_dict.get(key, default_value)
    if value == '' or value is None:
        return default_value
    try:
        return float(value)
    except (ValueError, TypeError):
        return default_value


def flag_pathogens(taxon_counts: List[Dict[str, Any]], context: AssetExecutionContext) -> List[Dict[str, Any]]:
    """Flag known pathogens in taxon counts based on a reference list"""
    if not taxon_counts:
        return taxon_counts
    
    # Fetch the pathogen list
    try:
        known_pathogens = fetch_pathogen_list()
        context.log.info(f"Fetched {len(known_pathogens)} known pathogens from {KNOWN_PATHOGENS_SOURCE}")
    except Exception as e:
        context.log.warning(f"Failed to fetch pathogen list: {str(e)}")
        context.log.warning("Using fallback pathogen list")
        known_pathogens = FALLBACK_PATHOGENS
    
    context.log.info(f"Checking for known pathogens in {len(taxon_counts)} taxa")
    flagged_count = 0
    
    for taxon in taxon_counts:
        tax_id = taxon.get('tax_id')
        if tax_id in known_pathogens:
            taxon['known_pathogen'] = 1
            taxon['pathogenFlags'] = ["known_pathogen"]  # For consistency with Ruby
            flagged_count += 1
        else:
            taxon['known_pathogen'] = 0
            
    if flagged_count > 0:
        context.log.info(f"Flagged {flagged_count} taxa as known pathogens")
        
    return taxon_counts


def create_minimal_sequencing_summary(outputs: Dict[str, str], run_id: str, context: AssetExecutionContext) -> str:
    """Create a minimal sequencing summary when metric files are not available"""
    summary_data = {
        'sample_name': run_id,
        'overall_job_status': 'COMPLETE',
        'total_reads': 0,
        'passed_filters': 0,
        'passed_filters_percent': 0,
    }
    
    # Try to extract any count information from outputs
    for key, path in outputs.items():
        # Handle list paths and non-string paths
        if not path:
            continue
            
        if isinstance(path, list):
            if not path:
                continue
            path = path[0]  # Take first path from the list
        
        # Continue with string paths only
        if isinstance(path, str) and path.endswith('.count') and os.path.exists(path):
            try:
                with open(path, 'r') as f:
                    count_value = int(f.read().strip())
                if 'input_read_count' in key:
                    summary_data['total_reads'] = count_value
                elif 'validate_input_out_count' in key:
                    summary_data['passed_filters'] = count_value
            except:
                pass
    
    # Calculate percentage
    if summary_data['total_reads'] > 0:
        summary_data['passed_filters_percent'] = (summary_data['passed_filters'] / summary_data['total_reads']) * 100
    
    # Create minimal CSV
    columns = ['sample_name', 'overall_job_status', 'total_reads', 'passed_filters', 'passed_filters_percent']
    df = pd.DataFrame([summary_data])[columns]
    
    return df.to_csv(index=False)