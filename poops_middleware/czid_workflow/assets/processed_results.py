import json
import os
import pandas as pd
from dagster import asset, AssetExecutionContext
from typing import Dict, Any, List, Set

from czid_workflow.partitions import fastq_run_partitions
from czid_workflow.resources.pathogen_list import fetch_pathogen_list, FALLBACK_PATHOGENS


@asset(
    partitions_def=fastq_run_partitions,
    io_manager_key="processed_results_io_manager"
)
def processed_fastq_results(context: AssetExecutionContext, czid_workflow_results: Dict[str, Any]) -> Dict[str, str]:
    """
    Asset that processes and formats the results from czid-workflows.
    Generates 4 output files:
    1. sample_taxon.csv - Main summary file with taxonomic results
        - Includes calculated RPM values based on actual total reads
        - Calculates z-scores based on background models
        - Computes aggregate scores for ranking
        - Handles species without corresponding genera with "fake genera"
        - Flags known pathogens using the official CZ ID pathogen list (from czid.org/pathogen_list)
    2. contigs.fasta - Assembly contigs
    3. contigs_summary.csv - Contig-level summary
    4. sequencing_summary.csv - Sequencing metrics summary
    
    This implementation closely mirrors the Ruby implementation in czid-web's PipelineReportService
    to ensure compatibility with downstream processing.
    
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
        
        context.log.info(f"Processing miniwdl outputs from workflow directory: {workflow_dir}")
        
        try:
            # 1. Process refined taxon counts to create sample_taxon.csv
            taxon_counts_path = outputs.get("czid_short_read_mngs.postprocess.refined_taxon_count_out_assembly_refined_taxon_counts_with_dcr_json")
            if taxon_counts_path and os.path.exists(taxon_counts_path):
                processed_results["sample_taxon.csv"] = process_taxon_counts_to_sample_taxon(taxon_counts_path, context)
            else:
                context.log.warning(f"Taxon counts file not found: {taxon_counts_path}")
                processed_results["sample_taxon.csv"] = "tax_id,tax_level,genus_tax_id,name,common_name,category,is_phage,agg_score,max_z_score,nt_z_score,nt_rpm,nt_count,nt_contigs,nt_contig_r,nt_percent_identity,nt_alignment_length,nt_e_value,nt_bg_mean,nt_bg_stdev,nt_bg_mean_mass_normalized,nt_bg_stdev_mass_normalized,nr_z_score,nr_rpm,nr_count,nr_contigs,nr_contig_r,nr_percent_identity,nr_alignment_length,nr_e_value,nr_bg_mean,nr_bg_stdev,nr_bg_mean_mass_normalized,nr_bg_stdev_mass_normalized,species_tax_ids,known_pathogen\n"
            
            # 2. Copy contigs.fasta directly if it exists
            contigs_path = outputs.get("czid_short_read_mngs.postprocess.assembly_out_assembly_contigs_fasta")
            if contigs_path and os.path.exists(contigs_path):
                with open(contigs_path, 'r') as f:
                    processed_results["contigs.fasta"] = f.read()
                context.log.info(f"Read contigs from: {contigs_path}")
            else:
                context.log.warning(f"Contigs file not found: {contigs_path}")
                processed_results["contigs.fasta"] = ""
            
            # 3. Process contig summary to create contigs_summary.csv
            contig_summary_path = outputs.get("czid_short_read_mngs.postprocess.contig_summary_out_assembly_combined_contig_summary_json")
            contig_coverage_path = outputs.get("czid_short_read_mngs.postprocess.coverage_out_assembly_contig_coverage_summary_csv")
            if contig_summary_path and os.path.exists(contig_summary_path):
                processed_results["contigs_summary.csv"] = process_contig_summary(contig_summary_path, contig_coverage_path, context)
            else:
                context.log.warning(f"Contig summary file not found: {contig_summary_path}")
                processed_results["contigs_summary.csv"] = "contig_name,read_count,contig_length,contig_coverage,NT.species_taxid,NT.genus_taxid,NT.family_taxid,NT.order_taxid,NT.class_taxid,NT.phylum_taxid,NT.kingdom_taxid,NT.superkingdom_taxid,NT.superkingdom_name,NT.Accession,NT.Percentage Identity,NT.Alignment Length,NT.Number of mismatches,NT.E-value,NT.Bitscore,NR.species_taxid,NR.genus_taxid,NR.family_taxid,NR.order_taxid,NR.class_taxid,NR.phylum_taxid,NR.kingdom_taxid,NR.superkingdom_taxid,NR.superkingdom_name,NR.Accession,NR.Percentage Identity,NR.Alignment Length,NR.Number of mismatches,NR.E-value,NR.Bitscore\n"
            
            # 4. Process validation input summary to create sequencing_summary.csv
            validate_input_path = outputs.get("czid_short_read_mngs.host_filter.validate_input_out_validate_input_summary_json")
            fastp_json_path = outputs.get("czid_short_read_mngs.host_filter.fastp_json")
            if validate_input_path or fastp_json_path:
                processed_results["sequencing_summary.csv"] = process_sequencing_summary(
                    validate_input_path, 
                    fastp_json_path, 
                    outputs, 
                    run_id, 
                    context
                )
            else:
                context.log.warning("No sequencing metrics files found")
                # Create a minimal sequencing summary with available data
                processed_results["sequencing_summary.csv"] = create_minimal_sequencing_summary(outputs, run_id, context)
                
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
            
            # Get taxonomy information
            lineage = row.get('lineage', {})
            
            # Extract category (superkingdom) info from lineage
            superkingdom_taxid = lineage.get('superkingdom_taxid', 0)
            category = 'Uncategorized'
            if superkingdom_taxid == 2:
                category = 'bacteria'
            elif superkingdom_taxid == 2157:
                category = 'archaea'
            elif superkingdom_taxid == 2759:
                category = 'eukaryota'
            elif superkingdom_taxid == 10239:
                category = 'viruses'
            elif superkingdom_taxid == 12884:
                category = 'viroids'
            
            # Determine if is phage - in Ruby implementation, this comes from a database
            # Here we're using a simple heuristic for demonstration
            is_phage = 'false'
            name = row.get('name', '')
            if 'phage' in name.lower() or (superkingdom_taxid == 10239 and 'bacterio' in name.lower()):
                is_phage = 'true'
            
            summary_row = {
                'tax_id': tax_id,
                'tax_level': row['tax_level'],
                'genus_tax_id': row.get('genus_taxid', ''),
                'name': row.get('name', ''),
                'common_name': row.get('common_name', ''),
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
            
            # Flag known pathogens
            if tax_id in known_pathogens:
                summary_row['known_pathogen'] = 1
            else:
                summary_row['known_pathogen'] = 0
                
            # Add row to our collection
            summary_data.append(summary_row)
        
        # Now compute aggregate scores after we have all the data
        context.log.info("Computing aggregate scores and max z-scores")
        compute_aggregate_scores(summary_data, context)
        
        # Create final DataFrame
        summary_df = pd.DataFrame(summary_data)
        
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
                              run_id: str, context: AssetExecutionContext) -> str:
    """Process sequencing metrics to create sequencing_summary CSV"""
    try:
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
        if validate_input_path and os.path.exists(validate_input_path):
            with open(validate_input_path, 'r') as f:
                validate_data = json.load(f)
            # Sum all read counts from validation
            total_reads = sum(validate_data.values())
            summary_data['total_reads'] = total_reads
        
        # Read fastp JSON for QC metrics if available
        if fastp_json_path and os.path.exists(fastp_json_path):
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
FAKE_GENUS_BASE = -2000000000

def compute_aggregate_scores(taxa_data: List[Dict[str, Any]], context: AssetExecutionContext) -> None:
    """
    Calculate aggregate scores and max z-scores for each taxon, similar to Ruby's compute_aggregate_scores
    Modifies taxa_data in place
    """
    # Create lookup dictionaries for species and genus
    species_data = {}
    genus_data = {}
    
    for taxon in taxa_data:
        tax_level = taxon.get('tax_level')
        tax_id = taxon.get('tax_id')
        
        if tax_level == 1:  # Species
            species_data[tax_id] = taxon
        elif tax_level == 2:  # Genus
            genus_data[tax_id] = taxon
    
    # Process each taxon for aggregate scores
    for taxon in taxa_data:
        # Get z-scores with appropriate fallbacks
        nt_z = _get_numeric(taxon, 'nt_z_score', 0)
        nr_z = _get_numeric(taxon, 'nr_z_score', 0)
        
        # Calculate max z-score from NT and NR
        max_z = max(nt_z, nr_z)
        
        # For species, include genus in aggregate calculation
        if taxon.get('tax_level') == 1:  # Species
            genus_id = taxon.get('genus_tax_id')
            genus = genus_data.get(genus_id, {})
            
            # Get genus z-scores with fallbacks (100 is default in Ruby when missing)
            genus_nt_z = _get_numeric(genus, 'nt_z_score', 100)
            genus_nr_z = _get_numeric(genus, 'nr_z_score', 100)
            
            # Update max z-score to include genus scores
            max_z = max(max_z, genus_nt_z, genus_nr_z)
            
            # Calculate aggregate score following Ruby algorithm
            # The formula multiplies species NT and NR z-scores, then takes the square root 
            # of the product of genus NT and NR z-scores, then multiplies these together
            agg_score = 0
            if nt_z > 0 and nr_z > 0:
                genus_factor = (genus_nt_z * genus_nr_z) ** 0.5
                agg_score = (nt_z * nr_z) * genus_factor
        else:
            # For genus level, simpler calculation
            agg_score = nt_z * nr_z if nt_z > 0 and nr_z > 0 else 0
        
        # Update taxon with calculated scores
        taxon['max_z_score'] = max_z
        taxon['agg_score'] = agg_score
    
    context.log.info(f"Computed aggregate scores for {len(taxa_data)} taxa")


def handle_missing_genera(df: pd.DataFrame, context: AssetExecutionContext) -> pd.DataFrame:
    """
    Handle species without corresponding genera by creating "fake genera" entries.
    This mirrors Ruby's ReportsHelper.add_missing_genera implementation.
    """
    # Make a copy to avoid modifying the input
    result_df = df.copy()
    
    # Find species without genus entries
    species_rows = result_df[result_df['tax_level'] == 1]
    all_genera_ids = set(result_df[result_df['tax_level'] == 2]['tax_id'])
    species_genus_ids = set(species_rows['genus_taxid'].unique())
    
    missing_genera = species_genus_ids - all_genera_ids
    if not missing_genera:
        return result_df  # No missing genera
    
    context.log.info(f"Found {len(missing_genera)} missing genera for species")
    
    # Create fake genus entries
    fake_genera_rows = []
    for genus_id in missing_genera:
        if not genus_id or pd.isna(genus_id):
            continue
            
        # Find first species with this genus to use as template
        template_species = species_rows[species_rows['genus_taxid'] == genus_id].iloc[0]
        
        # Create fake genus entry
        fake_genus_id = FAKE_GENUS_BASE - genus_id  # Same formula as Ruby
        fake_genus = template_species.copy()
        fake_genus['tax_id'] = fake_genus_id
        fake_genus['tax_level'] = 2  # Genus level
        fake_genus['genus_taxid'] = fake_genus_id  # Self-reference for genus
        
        # Modify name to indicate it's a fake container
        species_name = template_species.get('name', f"taxon {template_species['tax_id']}")
        fake_genus['name'] = f"Ad hoc bucket for {species_name.lower()}"
        
        fake_genera_rows.append(fake_genus)
    
    # Add fake genera to dataframe
    if fake_genera_rows:
        fake_genera_df = pd.DataFrame(fake_genera_rows)
        result_df = pd.concat([result_df, fake_genera_df], ignore_index=True)
        context.log.info(f"Added {len(fake_genera_rows)} fake genera entries")
    
    return result_df


def _get_numeric(data_dict: Dict[str, Any], key: str, default_value: float = 0) -> float:
    """Helper function to safely get numeric values from dictionaries"""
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
        if path and isinstance(path, str) and path.endswith('.count') and os.path.exists(path):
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