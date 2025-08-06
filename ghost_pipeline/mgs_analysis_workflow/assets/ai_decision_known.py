import os
import asyncio
import time
from typing import Any, Dict, List
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions

# Feature flags for testing
TESTING_MODE = os.getenv("LLM_TESTING_MODE", "false").lower() == "true"
SKIP_AI_DECISION = os.getenv("SKIP_AI_DECISION", "false").lower() == "true"


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    required_resource_keys={"openai_client"},
    description="Uses OpenAI LLM to classify positive pathogen detections with parallel batch processing",
)
def ai_decision_known(
    context: AssetExecutionContext,
    filter_known_pathogens: pd.DataFrame,
    known_pathogen_asset: pd.DataFrame,
    negative_control_data: pd.DataFrame,
) -> pd.DataFrame:
    """
    Analyzes positive pathogen detections using OpenAI with parallel batch processing.

    This asset enriches positive detections with full metrics from known_pathogen_asset,
    groups them by pathogen name for intelligent batching, and processes batches in
    parallel with configurable concurrency.

    Args:
        context: Dagster asset execution context
        filter_known_pathogens: Positive pathogen detections
        known_pathogen_asset: Known pathogens with full detection metrics
        negative_control_data: Data from water control samples (negative controls)

    Returns:
        DataFrame with LLM decision results
    """
    # Check if we should skip AI decision processing
    if SKIP_AI_DECISION:
        context.log.info("SKIP_AI_DECISION is True - skipping AI decision processing")
        # Return the positive detection asset as-is, with required columns for downstream processing
        result_df = filter_known_pathogens.copy()
        if 'llm_decision' not in result_df.columns:
            result_df['llm_decision'] = 'Skipped'
        if 'llm_confidence' not in result_df.columns:
            result_df['llm_confidence'] = 'Skipped'
        if 'llm_explanation' not in result_df.columns:
            result_df['llm_explanation'] = 'AI decision processing was skipped'
        if 'llm_recommendations' not in result_df.columns:
            result_df['llm_recommendations'] = 'None'
        if 'llm_processing_time' not in result_df.columns:
            result_df['llm_processing_time'] = 0
        return result_df

    context.log.info(
        f"Starting parallel LLM decision for {len(filter_known_pathogens)} positive detections"
    )

    # Load the prompt
    known_prompt_path = os.path.join(os.path.dirname(__file__), "..", "prompts/known_pathogen_prompt.txt")
    with open(known_prompt_path, "r") as f:
        system_prompt = f.read()

    # Convert tax_id to string for merging
    filter_known_pathogens["tax_id"] = filter_known_pathogens["tax_id"].astype(str)
    
    # Extract set of taxids from negative controls for efficient lookups
    control_taxids = set()
    if not negative_control_data.empty:
        negative_control_data["tax_id"] = negative_control_data["tax_id"].astype(str)
        control_taxids = set(negative_control_data["tax_id"].unique())
        context.log.info(f"Found {len(control_taxids)} unique taxids in negative control samples")
    else:
        context.log.info("No negative control data available for comparison")

    # Get configuration from OpenAI resource
    openai_client = context.resources.openai_client
    max_detections_per_batch = openai_client.max_detections_per_batch
    max_concurrent = openai_client.max_concurrent_requests

    # Group detections by pathogen name for intelligent batching
    grouped_data = filter_known_pathogens.groupby('name', group_keys=False)
    
    # Collect all groups and sort by group size (process larger groups first)
    pathogen_groups = [(name, group) for name, group in grouped_data]
    pathogen_groups.sort(key=lambda x: len(x[1]), reverse=True)

    # Build batches intelligently - keep pathogen groups together
    batches = []
    current_batch = []
    
    for pathogen_name, pathogen_group in pathogen_groups:
        # Sort samples within each pathogen group by RPM (highest first)
        pathogen_sorted = pathogen_group.sort_values('nt_rpm', ascending=False)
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
        unique_pathogens = batch['name'].nunique()
        batch_info.append(f"Batch {i+1}: {len(batch)} detections, {unique_pathogens} pathogen(s)")
    
    context.log.info(f"Created {len(batches)} pathogen-grouped batches with {total_detections} total detections")
    context.log.info(f"Max concurrent workers: {max_concurrent}, Max detections per batch: {max_detections_per_batch}")
    for info in batch_info:
        context.log.info(f"  {info}")

    # Process batches in parallel
    all_results = []
    
    if max_concurrent <= 1:
        # Sequential processing if concurrency is disabled
        for i, batch in enumerate(batches):
            context.log.info(f"Processing batch {i+1}/{len(batches)} sequentially")
            batch_results = process_batch_sync(context, batch, system_prompt, control_taxids, i+1)
            all_results.extend(batch_results)
    else:
        # Parallel processing with ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=max_concurrent) as executor:
            # Submit all batch processing tasks
            futures = {
                executor.submit(process_batch_sync, context, batch, system_prompt, control_taxids, i+1): i
                for i, batch in enumerate(batches)
            }
            
            # Collect results as they complete
            for future in as_completed(futures):
                batch_idx = futures[future]
                try:
                    batch_results = future.result()
                    all_results.extend(batch_results)
                    context.log.info(f"Completed batch {batch_idx+1}/{len(batches)}")
                except Exception as e:
                    context.log.error(f"Error processing batch {batch_idx+1}: {str(e)}")

    # Create results dataframe
    results_df = pd.DataFrame(all_results)

    # Log summary statistics
    context.log.info(
        f"Parallel decision complete. Processed {len(results_df)} detections using {max_concurrent} concurrent workers"
    )

    if not results_df.empty:
        call_counts = results_df["final_call"].value_counts()
        context.log.info("decision summary:")
        for call, count in call_counts.items():
            context.log.info(f"  {call}: {count} ({count/len(results_df)*100:.1f}%)")

    return results_df


def process_batch_sync(
    context: AssetExecutionContext,
    batch: pd.DataFrame,
    system_prompt: str,
    control_taxids: set,
    batch_num: int
) -> List[Dict[str, Any]]:
    """Process a single batch of detections through the LLM synchronously."""
    results = []

    # Convert tax_id column to string once before the loop
    batch["tax_id_str"] = batch["tax_id"].astype(str)
    
    # Prepare batch data for the prompt
    batch_data = []
    for idx, row in batch.iterrows():
        # Check if this taxid is present in control samples - using pre-converted string
        tax_id = row["tax_id_str"]
        present_in_controls = tax_id in control_taxids
        
        # Enhanced detection data structure aligned with the updated prompt
        detection_data = {
            "Taxon": row["name"],
            "NT_ReadCount": row.get("nt_count", 0),
            "NT_RPM": row.get("nt_rpm", 0),
            "NT_Contigs": row.get("nt_contigs", 0),
            "NR_ReadCount": row.get("nr_count", 0),
            "NR_RPM": row.get("nr_rpm", 0),
            "NR_Contigs": row.get("nr_contigs", 0),
            "Z_Score": row.get("nt_z_score", 0),
            "AlignmentMetrics": {
                "PercentIdentity": row.get("nt_percent_identity", 0),
                "AlignmentLength": row.get("nt_alignment_length", 0),
                "E_Value": row.get("nt_e_value", 0),
            },
            "SampleMetadata": {
                "SampleName": row["sample_name"],
                "WaterControl": row.get("water_control", "Unknown"),
                "HostOrganism": row.get("host_organism", "Unknown"),
                "CollectionLocation": row.get("collection_location", "Unknown"),
                "CollectionDate": row.get("collection_date", "Unknown"),
                "SampleType": row.get("sample_type", "Unknown"),
            },
            "TaxID": tax_id,
            "Category": row.get("category", ""),
            "PresentInControls": present_in_controls
        }
        batch_data.append(detection_data)

    try:
        context.log.info(f"Processing batch {batch_num} with {len(batch_data)} detections")
        
        # Get OpenAI client from resources
        client = context.resources.openai_client
        
        # Use the batch analysis method from the OpenAI resource
        analyses = client.analyze_pathogen_batch(system_prompt, batch_data)
        
        # Process each analysis result
        for i, analysis in enumerate(analyses):
            if i >= len(batch):  # Safety check
                break
                
            row = batch.iloc[i]
            
            # Check if this taxid is present in control samples - using pre-converted string
            tax_id = row["tax_id_str"]
            present_in_controls = tax_id in control_taxids
            
            # Enhanced result extraction based on updated prompt structure
            result = {
                "sample_name": row["sample_name"],
                "tax_id": tax_id,
                "taxon": analysis.get("Taxon", row["name"]),
                "category": row["category"],
                "final_call": analysis.get("FinalCall", "Ambiguous"),
                "rationale": analysis.get("Rationale", ""),
                "alignment_quality": analysis.get("AlignmentQuality", "Unknown"),
                "contamination_check": analysis.get("ContaminationCheck", "Unknown"),
                "contextual_match": analysis.get("ContextualMatch", "Unknown"),
                "priority_pathogen": analysis.get("PriorityPathogen", "Unknown"),
                "priority_pathogen_rationale": analysis.get("PriorityPathogenRationale", ""),
                "present_in_controls": present_in_controls,
                "batch_num": batch_num,
            }
            results.append(result)
            
        context.log.info(f"Successfully processed batch {batch_num} with {len(results)} results")
        
    except Exception as e:
        context.log.error(f"Error processing batch {batch_num}: {str(e)}")
        # For each row in the batch, add a fallback result with error indication
        for _, row in batch.iterrows():
            # Check if this taxid is present in control samples - using pre-converted string
            tax_id = row["tax_id_str"]
            present_in_controls = tax_id in control_taxids
            
            results.append({
                "sample_name": row["sample_name"],
                "tax_id": tax_id,
                "taxon": row["name"],
                "category": row["category"],
                "final_call": "Error",
                "rationale": f"Error during processing: {str(e)}",
                "alignment_quality": "Unknown",
                "contamination_check": "Unknown",
                "contextual_match": "Unknown",
                "priority_pathogen": "Unknown",
                "priority_pathogen_rationale": "",
                "present_in_controls": present_in_controls,
                "batch_num": batch_num,
            })

    return results