import os
import random
import re
import time
from typing import Any, Dict, List
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions

# Feature flag for testing - limits processing to 1 batch
TESTING_MODE = os.getenv("LLM_TESTING_MODE", "false").lower() == "true"

# Configuration: Maximum number of BLAST results to keep per tax_id per sample
MAX_BLAST_RESULTS_PER_TAXID = int(os.getenv("MAX_BLAST_RESULTS_PER_TAXID", "1"))


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    required_resource_keys={"openai_client"},
    description="Merges BLAST results with unknown pathogen data and processes through AI decision workflow",
)
def ai_decision_unknown(
    context: AssetExecutionContext,
    contig_blast_results_filter: pd.DataFrame,
    filter_unknown_pathogens: pd.DataFrame,
) -> pd.DataFrame:
    """
    Merges BLAST results with unknown pathogen data and processes through AI decision workflow.

    This asset:
    1. Merges BLAST results with unknown pathogen data columns
    2. Structures data for the unknown pathogen AI workflow
    3. Processes through OpenAI with unknown pathogen prompt
    4. Returns structured AI decision results

    Args:
        context: Dagster asset execution context
        contig_blast_results_filter: Filtered BLAST results
        filtered_unknown_pathogen_asset: Filtered unknown pathogen data

    Returns:
        DataFrame with AI decision results for unknown pathogen workflow
    """

    context.log.info(f"Starting unknown pathogen AI workflow")
    context.log.info(f"BLAST results: {len(contig_blast_results_filter)} records")
    context.log.info(f"Unknown pathogen data: {len(filter_unknown_pathogens)} records")

    if contig_blast_results_filter.empty:
        context.log.warning("No BLAST results available for AI analysis")
        return pd.DataFrame()

    if filter_unknown_pathogens.empty:
        context.log.warning("No unknown pathogen data available for merging")
        return pd.DataFrame()

    # Filter BLAST results to keep only top N results by bit_score per tax_id per sample
    filtered_blast_results = filter_blast_by_max_bit_score(
        contig_blast_results_filter,
        MAX_BLAST_RESULTS_PER_TAXID,
        context
    )

    # Merge filtered BLAST results with unknown pathogen data (only rows with BLAST results)
    merged_data = merge_blast_with_unknown_pathogen(
        filtered_blast_results,
        filter_unknown_pathogens,
        context
    )

    if merged_data.empty:
        context.log.warning("No records after merging BLAST and unknown pathogen data")
        return pd.DataFrame()

    # Load the unknown pathogen prompt
    unknown_prompt_path = os.path.join(os.path.dirname(__file__), "..", "prompts/unknown_pathogen_prompt.txt")
    with open(unknown_prompt_path, "r") as f:
        system_prompt = f.read()

    # Get configuration from OpenAI resource
    openai_client = context.resources.openai_client
    # Reduce batch size significantly for unknown pathogen workflow due to larger prompt
    max_detections_per_batch = min(3, openai_client.max_detections_per_batch)  # Much smaller batches
    max_concurrent = openai_client.max_concurrent_requests

    # Group by scientific name from BLAST results for intelligent batching
    grouped_data = merged_data.groupby('scientific_name', group_keys=False)

    # Collect all groups and sort by group size (process larger groups first)
    pathogen_groups = [(name, group) for name, group in grouped_data]
    pathogen_groups.sort(key=lambda x: len(x[1]), reverse=True)

    # Build batches intelligently - keep pathogen groups together
    batches = []
    current_batch = []

    for pathogen_name, pathogen_group in pathogen_groups:
        # Sort samples within each pathogen group by bit score (highest first)
        pathogen_sorted = pathogen_group.sort_values('contig_length', ascending=False)[:max_detections_per_batch]
        pathogen_data = pathogen_sorted.to_dict('records')

        # Check if adding this pathogen group would exceed the batch limit
        if current_batch and (len(current_batch) + len(pathogen_data)) > max_detections_per_batch:
            # Create batch with current data (don't split pathogen groups)
            if current_batch:
                batches.append(pd.DataFrame(current_batch))
                current_batch = []

        # Add the entire pathogen group to current batch
        current_batch.extend(pathogen_data)

        # If this pathogen group alone exceeds the limit, create a batch with just this group
        if len(pathogen_data) >= max_detections_per_batch:
            batches.append(pd.DataFrame(current_batch))
            current_batch = []

        if TESTING_MODE and len(batches) >= 1:
            context.log.info("Testing mode enabled - stopping after 1 batch")
            break

    # Add any remaining detections in the last batch
    if current_batch and (not TESTING_MODE or len(batches) < 1):
        batches.append(pd.DataFrame(current_batch))

    # Log batching statistics
    total_detections = sum(len(batch) for batch in batches)
    batch_info = []
    for i, batch in enumerate(batches):
        unique_pathogens = batch['scientific_name'].nunique()
        batch_info.append(f"Batch {i+1}: {len(batch)} detections, {unique_pathogens} pathogen(s)")

    context.log.info(f"Created {len(batches)} pathogen-grouped batches with {total_detections} total detections")
    context.log.info(f"Max concurrent workers: {max_concurrent}, Max detections per batch: {max_detections_per_batch}")
    for info in batch_info:
        context.log.info(f"  {info}")

    # Phase 3: Use parallel processing with rate limiting for unknown pathogen workflow
    all_results = []

    # Check if parallel processing is enabled
    if openai_client.enable_parallel_unknown and max_concurrent > 1:
        context.log.info(f"Processing {len(batches)} batches in parallel with rate limiting (max_concurrent: {max_concurrent})")
        
        # Process batches in parallel with ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=max_concurrent) as executor:
            # Submit all batch processing tasks
            futures = {
                executor.submit(process_unknown_pathogen_batch_with_rate_limiting, context, batch, system_prompt, i+1, openai_client): i
                for i, batch in enumerate(batches)
            }
            
            # Collect results as they complete
            for future in as_completed(futures):
                batch_idx = futures[future]
                try:
                    batch_results = future.result()
                    all_results.extend(batch_results)
                    context.log.info(f"Completed batch {batch_idx+1}/{len(batches)} in parallel")
                except Exception as e:
                    context.log.error(f"Error processing batch {batch_idx+1} in parallel: {str(e)}")
                    # Continue with other batches
                    continue
    else:
        # Fall back to sequential processing
        context.log.info(f"Processing {len(batches)} batches sequentially (parallel processing disabled)")
        for i, batch in enumerate(batches):
            context.log.info(f"Processing batch {i+1}/{len(batches)}")
            try:
                batch_results = process_unknown_pathogen_batch_sync(context, batch, system_prompt, i+1)
                all_results.extend(batch_results)
                context.log.info(f"Completed batch {i+1}/{len(batches)} successfully")
            except Exception as e:
                context.log.error(f"Error processing batch {i+1}: {str(e)}")
                # Continue with next batch instead of failing completely
                continue

    # Create results dataframe
    results_df = pd.DataFrame(all_results)

    # Log summary statistics
    context.log.info(
        f"Unknown pathogen AI analysis complete. Processed {len(results_df)} detections using {max_concurrent} concurrent workers"
    )

    if not results_df.empty:
        call_counts = results_df["detection_call"].value_counts()
        context.log.info("Detection call summary:")
        for call, count in call_counts.items():
            context.log.info(f"  {call}: {count} ({count/len(results_df)*100:.1f}%)")

    return results_df


def merge_blast_with_unknown_pathogen(
    blast_results: pd.DataFrame,
    unknown_pathogen_data: pd.DataFrame,
    context: AssetExecutionContext
) -> pd.DataFrame:
    """
    Merge BLAST results with unknown pathogen data.

    Args:
        blast_results: Filtered BLAST results
        unknown_pathogen_data: Unknown pathogen data
        context: Dagster asset execution context

    Returns:
        Merged DataFrame with both BLAST and unknown pathogen information
    """

    context.log.info("Merging BLAST results with unknown pathogen data")

    # Extract tax_id from BLAST results original_tax_id (from the query sequence)
    blast_results = blast_results.copy()
    blast_results['original_tax_id'] = blast_results['original_tax_id'].astype(str)

    # Ensure tax_id in unknown pathogen data is string
    unknown_pathogen_data = unknown_pathogen_data.copy()
    unknown_pathogen_data['tax_id'] = unknown_pathogen_data['tax_id'].astype(str)

    # Merge on tax_id (original_tax_id from BLAST matches tax_id from unknown pathogen)
    # Use 'inner' join to ONLY include rows that have BLAST results
    merged_data = pd.merge(
        blast_results,
        unknown_pathogen_data[[
            'tax_id', 'nt_z_score', 'nt_rpm', 'nt_count', 'nt_contigs',
            'nr_z_score', 'nr_rpm', 'nr_count', 'nr_contigs',
            'sample_name', 'quality_control', 'host_organism', 'sample_type',
            'collection_date', 'collection_location', 'sequencer', 'Sample ID',
            'water_control'
        ]],
        left_on='original_tax_id',
        right_on='tax_id',
        how='inner',  # This ensures we only get rows that exist in BLAST results
        suffixes=('', '_unknown')
    )

    # Drop duplicate tax_id column from merge
    if 'tax_id_unknown' in merged_data.columns:
        merged_data = merged_data.drop('tax_id_unknown', axis=1)

    context.log.info(f"Merged {len(merged_data)} records from {len(blast_results)} BLAST results and {len(unknown_pathogen_data)} unknown pathogen records")

    # Log merge statistics
    merge_rate = (len(merged_data) / len(blast_results) * 100) if len(blast_results) > 0 else 0
    context.log.info(f"Merge rate: {merge_rate:.1f}% of BLAST results matched with unknown pathogen data")
    context.log.info(f"Processing only {len(merged_data)} records with BLAST results (NOT all {len(unknown_pathogen_data)} unknown pathogen records)")

    return merged_data


def process_unknown_pathogen_batch_sync(
    context: AssetExecutionContext,
    batch: pd.DataFrame,
    system_prompt: str,
    batch_num: int
) -> List[Dict[str, Any]]:
    """Process a single batch of unknown pathogen detections through the LLM synchronously."""
    results = []

    # Prepare batch data for the unknown pathogen prompt - keep simplified format for compatibility
    # with the OpenAI resource's _analyze_unknown_pathogen_batch method
    batch_data = []
    for idx, row in batch.iterrows():
        # Check if we have query/subject positions
        has_positions = all(col in row.index for col in ['q_start', 'q_end', 's_start', 's_end'])

        # Structure to match OpenAI resource expectations while including all BLAST details
        detection_data = {
            "Sample": row["sample_name"],
            "Contig": row["contig_name"],
            "BLAST": {
                "Species": row["scientific_name"],
                "TaxID": row["tax_id"],
                "Identity": row["identity_percent"],
                "AlignmentLength": row["alignment_length"],
                "Coverage": round(row["query_coverage"] * 100, 1),
                "EValue": row["e_value"],
                "BitScore": row["bit_score"],
                "Confidence": row["confidence_level"]
            },
            "Metrics": {
                "NT_Reads": row.get("nt_count", 0),
                "NT_RPM": row.get("nt_rpm", 0),
                "NT_Contigs": row.get("nt_contigs", 0),
                "NR_Reads": row.get("nr_count", 0),
                "NR_RPM": row.get("nr_rpm", 0),
                "Z_Score": row.get("nt_z_score", 0)
            },
            "Context": {
                "WaterControl": row.get("water_control", "N/A"),
                "Host": row.get("host_organism", "N/A"),
                "Location": row.get("collection_location", "N/A"),
                "SampleType": row.get("sample_type", "N/A")
            },
            # Additional BLAST details that may be needed
            "BLASTDetails": {
                "OriginalTaxID": row["original_tax_id"],
                "SubjectDescription": row.get("subject_description", ""),
                "Database": row.get("blast_database", "nt_viruses")
            }
        }

        # Add position data if available
        if has_positions:
            detection_data["BLAST"]["QueryStart"] = row["q_start"]
            detection_data["BLAST"]["QueryEnd"] = row["q_end"]
            detection_data["BLAST"]["SubjectStart"] = row["s_start"]
            detection_data["BLAST"]["SubjectEnd"] = row["s_end"]

        # Add mismatches and gaps if available
        if "mismatches" in row.index:
            detection_data["BLAST"]["Mismatches"] = row["mismatches"]
        if "gap_opens" in row.index:
            detection_data["BLAST"]["GapOpens"] = row["gap_opens"]

        batch_data.append(detection_data)

    try:
        context.log.info(f"Processing unknown pathogen batch {batch_num} with {len(batch_data)} detections")

        # Get OpenAI client from resources
        client = context.resources.openai_client

        # Process with retry logic for rate limits
        analyses = process_with_retry(client, system_prompt, batch_data, batch_num, context)

        # Debug: Log what we're getting from OpenAI
        context.log.info(f"[DBG] Processing {len(analyses)} analyses from OpenAI")
        if analyses and len(analyses) > 0:
            context.log.info(f"[DBG] First analysis type: {type(analyses[0])}")
            if isinstance(analyses[0], dict):
                context.log.info(f"[DBG] First analysis keys: {list(analyses[0].keys())}")

        # Process each analysis result
        for i, analysis in enumerate(analyses):
            if i >= len(batch):  # Safety check
                break

            row = batch.iloc[i]

            # Handle cases where analysis might be a string or have unexpected format
            if not isinstance(analysis, dict):
                context.log.warning(f"Analysis {i} is not a dictionary: {type(analysis)}")
                # Create error result
                result = {
                    "sample_name": row["sample_name"],
                    "contig_name": row["contig_name"],
                    "original_tax_id": row["original_tax_id"],
                    "blast_tax_id": row["tax_id"],
                    "blast_species": row["scientific_name"],
                    "blast_confidence": row["confidence_level"],
                    "blast_identity": row["identity_percent"],
                    "blast_coverage": row["query_coverage"],
                    "blast_evalue": row["e_value"],
                    "blast_bit_score": row["bit_score"],
                    "nt_count": row.get("nt_count", 0),
                    "nt_rpm": row.get("nt_rpm", 0),
                    "nt_z_score": row.get("nt_z_score", 0),
                    "nr_count": row.get("nr_count", 0),
                    "nr_rpm": row.get("nr_rpm", 0),
                    "detection_call": "Error",
                    "confidence_level": "Unknown",
                    "priority_level": "Unknown",
                    "comprehensive_rationale": f"Invalid analysis format: {str(analysis)[:100]}",
                    "species_identification": row["scientific_name"],
                    "identification_confidence": "Unknown",
                    "contamination_risk": "Unknown",
                    "biological_plausibility": "Unknown",
                    "contextual_match": "Unknown",
                    "pathogen_significance": "Unknown",
                    "zoonotic_potential": "Unknown",
                    "bsl_level": "Unknown",
                    "batch_num": batch_num,
                    "analysis_type": "unknown_pathogen_blast",
                    "water_control": row.get("water_control", "Unknown"),
                    "host_organism": row.get("host_organism", "Unknown"),
                    "collection_location": row.get("collection_location", "Unknown"),
                    "sample_type": row.get("sample_type", "Unknown")
                }
                results.append(result)
                continue

            # Extract result from unknown pathogen analysis
            # The analysis should have the structure shown in the sample: SampleName, ContigAnalysis, TaxonSummary, etc.
            result = {
                "sample_name": row["sample_name"],
                "contig_name": row["contig_name"],
                "original_tax_id": row["original_tax_id"],
                "blast_tax_id": row["tax_id"],
                "blast_species": row["scientific_name"],
                "blast_confidence": row["confidence_level"],
                "blast_identity": row["identity_percent"],
                "blast_coverage": row["query_coverage"],
                "blast_evalue": row["e_value"],
                "blast_bit_score": row["bit_score"],

                # Unknown pathogen metrics
                "nt_count": row.get("nt_count", 0),
                "nt_rpm": row.get("nt_rpm", 0),
                "nt_z_score": row.get("nt_z_score", 0),
                "nr_count": row.get("nr_count", 0),
                "nr_rpm": row.get("nr_rpm", 0),

                # AI Decision Results from FinalClassification
                "detection_call": analysis.get("FinalClassification", {}).get("DetectionCall", "Unknown"),
                "confidence_level": analysis.get("FinalClassification", {}).get("ConfidenceLevel", "Unknown"),
                "priority_level": analysis.get("FinalClassification", {}).get("PriorityLevel", "Unknown"),
                "comprehensive_rationale": analysis.get("FinalClassification", {}).get("ComprehensiveRationale", ""),

                # Detailed assessment from various sections
                "species_identification": analysis.get("TaxonSummary", {}).get("FinalTaxonID", row["scientific_name"]),
                "identification_confidence": analysis.get("TaxonSummary", {}).get("IdentificationConfidence", "Unknown"),
                "contamination_risk": analysis.get("DetectionAssessment", {}).get("ContaminationRisk", "Unknown"),
                "biological_plausibility": analysis.get("DetectionAssessment", {}).get("BiologicalPlausibility", "High") if "High" in str(analysis.get("DetectionAssessment", {}).get("BiologicalPlausibility", "")) else "Unknown",
                "contextual_match": "High" if analysis.get("DetectionAssessment", {}).get("ContextualMatch", "") else "Unknown",
                "pathogen_significance": analysis.get("PathogenSignificance", {}).get("PublicHealthConcern", "Unknown"),
                "zoonotic_potential": analysis.get("PathogenSignificance", {}).get("ZoonoticPotential", "Unknown"),
                "bsl_level": analysis.get("PathogenSignificance", {}).get("BSLLevel", "Unknown"),

                # Metadata
                "batch_num": batch_num,
                "analysis_type": "unknown_pathogen_blast",
                "water_control": row.get("water_control", "Unknown"),
                "host_organism": row.get("host_organism", "Unknown"),
                "collection_location": row.get("collection_location", "Unknown"),
                "sample_type": row.get("sample_type", "Unknown")
            }
            results.append(result)

        context.log.info(f"Successfully processed unknown pathogen batch {batch_num} with {len(results)} results")

    except Exception as e:
        context.log.error(f"Error processing unknown pathogen batch {batch_num}: {str(e)}")
        # For each row in the batch, add a fallback result with error indication
        for _, row in batch.iterrows():
            results.append({
                "sample_name": row["sample_name"],
                "contig_name": row["contig_name"],
                "original_tax_id": row["original_tax_id"],
                "blast_tax_id": row["tax_id"],
                "blast_species": row["scientific_name"],
                "blast_confidence": row["confidence_level"],
                "blast_identity": row["identity_percent"],
                "blast_coverage": row["query_coverage"],
                "blast_evalue": row["e_value"],
                "blast_bit_score": row["bit_score"],
                "nt_count": row.get("nt_count", 0),
                "nt_rpm": row.get("nt_rpm", 0),
                "nt_z_score": row.get("nt_z_score", 0),
                "nr_count": row.get("nr_count", 0),
                "nr_rpm": row.get("nr_rpm", 0),
                "detection_call": "Error",
                "confidence_level": "Unknown",
                "priority_level": "Unknown",
                "comprehensive_rationale": f"Error during processing: {str(e)}",
                "species_identification": row["scientific_name"],
                "identification_confidence": "Unknown",
                "contamination_risk": "Unknown",
                "biological_plausibility": "Unknown",
                "contextual_match": "Unknown",
                "pathogen_significance": "Unknown",
                "zoonotic_potential": "Unknown",
                "bsl_level": "Unknown",
                "batch_num": batch_num,
                "analysis_type": "unknown_pathogen_blast",
                "water_control": row.get("water_control", "Unknown"),
                "host_organism": row.get("host_organism", "Unknown"),
                "collection_location": row.get("collection_location", "Unknown"),
                "sample_type": row.get("sample_type", "Unknown")
            })

    return results


def process_with_retry(client, system_prompt: str, batch_data: list, batch_num: int, context: AssetExecutionContext, max_retries: int = 5):
    """
    Process batch with exponential backoff retry logic for rate limits.

    Args:
        client: OpenAI client
        system_prompt: System prompt
        batch_data: Data to process
        batch_num: Batch number for logging
        context: Dagster context
        max_retries: Maximum number of retries

    Returns:
        Analysis results from OpenAI
    """

    for attempt in range(max_retries):
        try:
            # Add progressive delay between attempts
            if attempt > 0:
                # Base delay increases with each attempt
                base_delay = min(2 ** attempt, 60)  # Cap at 60 seconds
                # Add random jitter to avoid thundering herd
                jitter = random.uniform(0.1, 0.5) * base_delay
                total_delay = base_delay + jitter
                context.log.info(f"Batch {batch_num}, attempt {attempt + 1}: waiting {total_delay:.1f}s before retry")
                time.sleep(total_delay)
            else:
                # Initial delay to spread out requests
                initial_delay = random.uniform(1, 3)
                context.log.info(f"Batch {batch_num}: initial delay {initial_delay:.1f}s")
                time.sleep(initial_delay)

            # Make the API call
            context.log.info(f"Batch {batch_num}, attempt {attempt + 1}: calling OpenAI API")
            analyses = client.analyze_pathogen_batch(system_prompt, batch_data, context)
            context.log.info(f"Batch {batch_num}: successfully processed on attempt {attempt + 1}")
            return analyses

        except Exception as e:
            error_str = str(e)
            context.log.warning(f"Batch {batch_num}, attempt {attempt + 1} failed: {error_str}")

            # Check if it's a rate limit error
            if "rate_limit_exceeded" in error_str or "429" in error_str:
                # Try to extract wait time from error message
                wait_time_match = re.search(r'try again in (\d+\.?\d*)s', error_str)
                if wait_time_match:
                    suggested_wait = float(wait_time_match.group(1))
                    # Add buffer time to suggested wait
                    wait_time = suggested_wait + random.uniform(0.5, 2.0)
                    context.log.info(f"Rate limit hit, waiting {wait_time:.1f}s as suggested by API")
                    time.sleep(wait_time)

                # Continue to next attempt for rate limits
                if attempt < max_retries - 1:
                    continue
                else:
                    context.log.error(f"Batch {batch_num}: Max retries ({max_retries}) exceeded for rate limit")
                    raise e
            else:
                # For non-rate-limit errors, fail immediately
                context.log.error(f"Batch {batch_num}: Non-rate-limit error, failing immediately")
                raise e

    # Should not reach here
    raise Exception(f"Batch {batch_num}: Failed after {max_retries} attempts")


def filter_blast_by_max_bit_score(
    blast_df: pd.DataFrame,
    max_results_per_taxid: int,
    context: AssetExecutionContext
) -> pd.DataFrame:
    """
    Filter BLAST results to keep only the top N results by bit_score for each tax_id per sample.

    Args:
        blast_df: DataFrame with BLAST results
        max_results_per_taxid: Maximum number of results to keep per tax_id per sample
        context: Dagster execution context

    Returns:
        Filtered DataFrame with top N results by bit_score per tax_id per sample
    """
    if blast_df.empty:
        context.log.warning("No BLAST results to filter")
        return blast_df

    initial_count = len(blast_df)
    context.log.info(f"Filtering BLAST results: {initial_count} initial results")
    context.log.info(f"Keeping top {max_results_per_taxid} result(s) per tax_id per sample")

    # Group by sample_name and tax_id, then keep top N by bit_score
    filtered_results = []

    for (sample_name, tax_id), group in blast_df.groupby(['sample_name', 'tax_id']):
        # Sort by bit_score descending, then by identity_percent descending as tiebreaker
        sorted_group = group.sort_values(
            ['bit_score', 'identity_percent'],
            ascending=[False, False]
        )

        # Keep only top N results
        top_results = sorted_group.head(max_results_per_taxid)
        filtered_results.append(top_results)

        # Log filtering for this group
        if len(group) > max_results_per_taxid:
            context.log.info(
                f"Sample {sample_name}, tax_id {tax_id}: "
                f"kept {len(top_results)}/{len(group)} results "
                f"(top bit_score: {top_results.iloc[0]['bit_score']:.1f})"
            )

    # Combine all filtered results
    if filtered_results:
        result_df = pd.concat(filtered_results, ignore_index=True)
    else:
        result_df = pd.DataFrame()

    final_count = len(result_df)
    filtered_out = initial_count - final_count

    context.log.info(f"BLAST filtering complete: {final_count} results retained, {filtered_out} filtered out")

    if filtered_out > 0:
        context.log.info(f"Filtering efficiency: {filtered_out/initial_count*100:.1f}% reduction")

    return result_df


def process_unknown_pathogen_batch_with_rate_limiting(
    context: AssetExecutionContext,
    batch: pd.DataFrame,
    system_prompt: str,
    batch_num: int,
    openai_client
) -> List[Dict[str, Any]]:
    """
    Process a single batch of unknown pathogen detections through the LLM with rate limiting.
    
    This function is designed for parallel execution and uses the OpenAI resource's
    rate limiter to prevent API rate limit violations.
    
    Args:
        context: Dagster asset execution context
        batch: DataFrame containing batch of detections
        system_prompt: System prompt for the LLM
        batch_num: Batch number for logging
        openai_client: OpenAI resource instance with rate limiter
        
    Returns:
        List of analysis results
    """
    results = []

    # Prepare batch data for the unknown pathogen prompt - same format as sync version
    batch_data = []
    for idx, row in batch.iterrows():
        # Check if we have query/subject positions
        has_positions = all(col in row.index for col in ['q_start', 'q_end', 's_start', 's_end'])

        # Structure to match OpenAI resource expectations while including all BLAST details
        detection_data = {
            "Sample": row["sample_name"],
            "Contig": row["contig_name"],
            "BLAST": {
                "Species": row["scientific_name"],
                "TaxID": row["tax_id"],
                "Identity": row["identity_percent"],
                "AlignmentLength": row["alignment_length"],
                "Coverage": round(row["query_coverage"] * 100, 1),
                "EValue": row["e_value"],
                "BitScore": row["bit_score"],
                "Confidence": row["confidence_level"]
            },
            "Metrics": {
                "NT_Reads": row.get("nt_count", 0),
                "NT_RPM": row.get("nt_rpm", 0),
                "NT_Contigs": row.get("nt_contigs", 0),
                "NR_Reads": row.get("nr_count", 0),
                "NR_RPM": row.get("nr_rpm", 0),
                "Z_Score": row.get("nt_z_score", 0)
            },
            "Context": {
                "WaterControl": row.get("water_control", "N/A"),
                "Host": row.get("host_organism", "N/A"),
                "Location": row.get("collection_location", "N/A"),
                "SampleType": row.get("sample_type", "N/A")
            },
            # Additional BLAST details that may be needed
            "BLASTDetails": {
                "OriginalTaxID": row["original_tax_id"],
                "SubjectDescription": row.get("subject_description", ""),
                "Database": row.get("blast_database", "nt_viruses")
            }
        }

        # Add position data if available
        if has_positions:
            detection_data["BLAST"]["QueryStart"] = row["q_start"]
            detection_data["BLAST"]["QueryEnd"] = row["q_end"]
            detection_data["BLAST"]["SubjectStart"] = row["s_start"]
            detection_data["BLAST"]["SubjectEnd"] = row["s_end"]

        # Add mismatches and gaps if available
        if "mismatches" in row.index:
            detection_data["BLAST"]["Mismatches"] = row["mismatches"]
        if "gap_opens" in row.index:
            detection_data["BLAST"]["GapOpens"] = row["gap_opens"]

        batch_data.append(detection_data)

    try:
        context.log.info(f"Processing unknown pathogen batch {batch_num} with {len(batch_data)} detections (parallel)")

        # Phase 3: Use batch analysis with built-in rate limiting
        # The OpenAI resource now handles rate limiting internally
        analyses = openai_client.analyze_pathogen_batch(system_prompt, batch_data, context)

        # Debug: Log what we're getting from OpenAI
        context.log.info(f"[DBG] Processing {len(analyses)} analyses from OpenAI (parallel batch {batch_num})")
        if analyses and len(analyses) > 0:
            context.log.info(f"[DBG] First analysis type: {type(analyses[0])}")
            if isinstance(analyses[0], dict):
                context.log.info(f"[DBG] First analysis keys: {list(analyses[0].keys())}")

        # Process each analysis result - same logic as sync version
        for i, analysis in enumerate(analyses):
            if i >= len(batch):  # Safety check
                break

            row = batch.iloc[i]

            # Handle cases where analysis might be a string or have unexpected format
            if not isinstance(analysis, dict):
                context.log.warning(f"Analysis {i} is not a dictionary: {type(analysis)} (batch {batch_num})")
                # Create error result
                result = {
                    "sample_name": row["sample_name"],
                    "contig_name": row["contig_name"],
                    "original_tax_id": row["original_tax_id"],
                    "blast_tax_id": row["tax_id"],
                    "blast_species": row["scientific_name"],
                    "blast_confidence": row["confidence_level"],
                    "blast_identity": row["identity_percent"],
                    "blast_coverage": row["query_coverage"],
                    "blast_evalue": row["e_value"],
                    "blast_bit_score": row["bit_score"],
                    "nt_count": row.get("nt_count", 0),
                    "nt_rpm": row.get("nt_rpm", 0),
                    "nt_z_score": row.get("nt_z_score", 0),
                    "nr_count": row.get("nr_count", 0),
                    "nr_rpm": row.get("nr_rpm", 0),
                    "detection_call": "Error",
                    "confidence_level": "Unknown",
                    "priority_level": "Unknown",
                    "comprehensive_rationale": f"Invalid analysis format: {str(analysis)[:100]}",
                    "species_identification": row["scientific_name"],
                    "identification_confidence": "Unknown",
                    "contamination_risk": "Unknown",
                    "biological_plausibility": "Unknown",
                    "contextual_match": "Unknown",
                    "pathogen_significance": "Unknown",
                    "zoonotic_potential": "Unknown",
                    "bsl_level": "Unknown",
                    "batch_num": batch_num,
                    "analysis_type": "unknown_pathogen_blast_parallel",
                    "water_control": row.get("water_control", "Unknown"),
                    "host_organism": row.get("host_organism", "Unknown"),
                    "collection_location": row.get("collection_location", "Unknown"),
                    "sample_type": row.get("sample_type", "Unknown")
                }
                results.append(result)
                continue

            # Extract result from unknown pathogen analysis - same logic as sync version
            result = {
                "sample_name": row["sample_name"],
                "contig_name": row["contig_name"],
                "original_tax_id": row["original_tax_id"],
                "blast_tax_id": row["tax_id"],
                "blast_species": row["scientific_name"],
                "blast_confidence": row["confidence_level"],
                "blast_identity": row["identity_percent"],
                "blast_coverage": row["query_coverage"],
                "blast_evalue": row["e_value"],
                "blast_bit_score": row["bit_score"],

                # Unknown pathogen metrics
                "nt_count": row.get("nt_count", 0),
                "nt_rpm": row.get("nt_rpm", 0),
                "nt_z_score": row.get("nt_z_score", 0),
                "nr_count": row.get("nr_count", 0),
                "nr_rpm": row.get("nr_rpm", 0),

                # AI Decision Results from FinalClassification
                "detection_call": analysis.get("FinalClassification", {}).get("DetectionCall", "Unknown"),
                "confidence_level": analysis.get("FinalClassification", {}).get("ConfidenceLevel", "Unknown"),
                "priority_level": analysis.get("FinalClassification", {}).get("PriorityLevel", "Unknown"),
                "comprehensive_rationale": analysis.get("FinalClassification", {}).get("ComprehensiveRationale", ""),

                # Detailed assessment from various sections
                "species_identification": analysis.get("TaxonSummary", {}).get("FinalTaxonID", row["scientific_name"]),
                "identification_confidence": analysis.get("TaxonSummary", {}).get("IdentificationConfidence", "Unknown"),
                "contamination_risk": analysis.get("DetectionAssessment", {}).get("ContaminationRisk", "Unknown"),
                "biological_plausibility": analysis.get("DetectionAssessment", {}).get("BiologicalPlausibility", "High") if "High" in str(analysis.get("DetectionAssessment", {}).get("BiologicalPlausibility", "")) else "Unknown",
                "contextual_match": "High" if analysis.get("DetectionAssessment", {}).get("ContextualMatch", "") else "Unknown",
                "pathogen_significance": analysis.get("PathogenSignificance", {}).get("PublicHealthConcern", "Unknown"),
                "zoonotic_potential": analysis.get("PathogenSignificance", {}).get("ZoonoticPotential", "Unknown"),
                "bsl_level": analysis.get("PathogenSignificance", {}).get("BSLLevel", "Unknown"),

                # Metadata
                "batch_num": batch_num,
                "analysis_type": "unknown_pathogen_blast_parallel",
                "water_control": row.get("water_control", "Unknown"),
                "host_organism": row.get("host_organism", "Unknown"),
                "collection_location": row.get("collection_location", "Unknown"),
                "sample_type": row.get("sample_type", "Unknown")
            }
            results.append(result)

        context.log.info(f"Successfully processed unknown pathogen batch {batch_num} with {len(results)} results (parallel)")

    except Exception as e:
        context.log.error(f"Error processing unknown pathogen batch {batch_num} (parallel): {str(e)}")
        # For each row in the batch, add a fallback result with error indication
        for _, row in batch.iterrows():
            results.append({
                "sample_name": row["sample_name"],
                "contig_name": row["contig_name"],
                "original_tax_id": row["original_tax_id"],
                "blast_tax_id": row["tax_id"],
                "blast_species": row["scientific_name"],
                "blast_confidence": row["confidence_level"],
                "blast_identity": row["identity_percent"],
                "blast_coverage": row["query_coverage"],
                "blast_evalue": row["e_value"],
                "blast_bit_score": row["bit_score"],
                "nt_count": row.get("nt_count", 0),
                "nt_rpm": row.get("nt_rpm", 0),
                "nt_z_score": row.get("nt_z_score", 0),
                "nr_count": row.get("nr_count", 0),
                "nr_rpm": row.get("nr_rpm", 0),
                "detection_call": "Error",
                "confidence_level": "Unknown",
                "priority_level": "Unknown",
                "comprehensive_rationale": f"Error during parallel processing: {str(e)}",
                "species_identification": row["scientific_name"],
                "identification_confidence": "Unknown",
                "contamination_risk": "Unknown",
                "biological_plausibility": "Unknown",
                "contextual_match": "Unknown",
                "pathogen_significance": "Unknown",
                "zoonotic_potential": "Unknown",
                "bsl_level": "Unknown",
                "batch_num": batch_num,
                "analysis_type": "unknown_pathogen_blast_parallel",
                "water_control": row.get("water_control", "Unknown"),
                "host_organism": row.get("host_organism", "Unknown"),
                "collection_location": row.get("collection_location", "Unknown"),
                "sample_type": row.get("sample_type", "Unknown")
            })

    return results
