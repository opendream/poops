import os
import asyncio
import time
from typing import Any, Dict, List
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions

# Feature flag for testing - limits processing to 1 batch
TESTING_MODE = os.getenv("LLM_TESTING_MODE", "false").lower() == "true"


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    required_resource_keys={"openai_client"},
    description="Uses OpenAI LLM to classify positive pathogen detections with parallel batch processing",
)
def pathogen_classification_llm_parallel(
    context: AssetExecutionContext,
    positive_detection_asset: pd.DataFrame,
    known_pathogen_asset: pd.DataFrame,
) -> pd.DataFrame:
    """
    Analyzes positive pathogen detections using OpenAI with parallel batch processing.

    This asset enriches positive detections with full metrics from known_pathogen_asset,
    groups them by pathogen name for intelligent batching, and processes batches in
    parallel with configurable concurrency.

    Args:
        context: Dagster asset execution context
        positive_detection_asset: Positive pathogen detections
        known_pathogen_asset: Known pathogens with full detection metrics

    Returns:
        DataFrame with LLM classification results
    """
    context.log.info(
        f"Starting parallel LLM classification for {len(positive_detection_asset)} positive detections"
    )

    # Load the prompt
    original_prompt_path = os.path.join(os.path.dirname(__file__), "..", "prompt.txt")
    with open(original_prompt_path, "r") as f:
        system_prompt = f.read()

    # Enrich positive detections with full metrics from known_pathogen_asset
    metric_columns = [
        "tax_id",
        "sample_name",
        "nt_count",
        "nt_rpm",
        "nt_contigs",
        "nr_count",
        "nr_rpm",
        "nr_contigs",
        "nt_z_score",
        "nt_percent_identity",
        "nt_alignment_length",
        "nt_e_value",
        "water_control",
    ]

    # Convert tax_id to string for merging
    positive_detection_asset["tax_id"] = positive_detection_asset["tax_id"].astype(str)
    known_pathogen_asset["tax_id"] = known_pathogen_asset["tax_id"].astype(str)

    # Get available columns from known_pathogen_asset
    available_columns = [
        col for col in metric_columns if col in known_pathogen_asset.columns
    ]
    context.log.info(f"Enriching with columns: {available_columns}")

    enriched_data = pd.merge(
        positive_detection_asset,
        known_pathogen_asset[available_columns],
        on=["tax_id", "sample_name"],
        how="left",
    )

    # Get configuration from OpenAI resource
    openai_client = context.resources.openai_client
    max_detections_per_batch = openai_client.max_detections_per_batch
    max_concurrent = openai_client.max_concurrent_requests

    # Group detections by pathogen name for intelligent batching
    grouped_data = enriched_data.groupby('name', group_keys=False)
    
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
            batch_results = process_batch_sync(context, batch, system_prompt, i+1)
            all_results.extend(batch_results)
    else:
        # Parallel processing with ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=max_concurrent) as executor:
            # Submit all batch processing tasks
            futures = {
                executor.submit(process_batch_sync, context, batch, system_prompt, i+1): i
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
        f"Parallel classification complete. Processed {len(results_df)} detections using {max_concurrent} concurrent workers"
    )

    if not results_df.empty:
        call_counts = results_df["final_call"].value_counts()
        context.log.info("Classification summary:")
        for call, count in call_counts.items():
            context.log.info(f"  {call}: {count} ({count/len(results_df)*100:.1f}%)")

    return results_df


def process_batch_sync(
    context: AssetExecutionContext,
    batch: pd.DataFrame,
    system_prompt: str,
    batch_num: int
) -> List[Dict[str, Any]]:
    """Process a single batch of detections through the LLM synchronously."""
    results = []

    # Prepare batch data for the prompt
    batch_data = []
    for idx, row in batch.iterrows():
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
            },
            "SampleMetadata": {
                "SampleName": row["sample_name"],
            },
        }
        batch_data.append(detection_data)

    try:
        # Add rate limiting delay
        time.sleep(0.1)  # 100ms delay between requests
        
        # Call OpenAI API with batch
        context.log.info(f"Analyzing batch {batch_num} with {len(batch_data)} detections")

        openai_client = context.resources.openai_client
        analyses = openai_client.analyze_pathogen_batch(system_prompt, batch_data)

        # Process each analysis result
        for j, (_, row) in enumerate(batch.iterrows()):
            try:
                # Get corresponding analysis result
                if j < len(analyses):
                    analysis = analyses[j]
                    # Ensure analysis is a dictionary
                    if not isinstance(analysis, dict):
                        context.log.warning(
                            f"Analysis result {j+1} is not a dictionary: {type(analysis)}"
                        )
                        analysis = {
                            "FinalCall": "Error",
                            "Rationale": f"Invalid analysis format: {str(analysis)[:100]}",
                        }
                else:
                    context.log.warning(
                        f"No analysis result for detection {j+1} in batch {batch_num}"
                    )
                    analysis = {
                        "FinalCall": "Error",
                        "Rationale": "No analysis returned",
                    }

                # Extract results from LLM response
                result = {
                    "sample_name": row["sample_name"],
                    "tax_id": row["tax_id"],
                    "taxon": analysis.get("Taxon", row["name"]),
                    "category": row["category"],
                    "final_call": analysis.get("FinalCall", "Ambiguous"),
                    "rationale": analysis.get("Rationale", ""),
                    "alignment_quality": analysis.get("AlignmentQuality", "Unknown"),
                    "batch_num": batch_num,
                }

                results.append(result)

            except Exception as e:
                context.log.error(
                    f"Error processing analysis result {j+1} in batch {batch_num}: {str(e)}"
                )
                # Add failed result with error
                result = {
                    "sample_name": row["sample_name"],
                    "tax_id": row["tax_id"],
                    "taxon": row["name"],
                    "category": row["category"],
                    "final_call": "Error",
                    "rationale": f"Error processing result: {str(e)}",
                    "alignment_quality": "Unknown",
                    "batch_num": batch_num,
                }
                results.append(result)

    except Exception as e:
        context.log.error(f"Error processing batch {batch_num}: {str(e)}")
        # Add failed results for entire batch
        for _, row in batch.iterrows():
            result = {
                "sample_name": row["sample_name"],
                "tax_id": row["tax_id"],
                "taxon": row["name"],
                "category": row["category"],
                "final_call": "Error",
                "rationale": f"Batch processing error: {str(e)}",
                "alignment_quality": "Unknown",
                "batch_num": batch_num,
            }
            results.append(result)

    return results