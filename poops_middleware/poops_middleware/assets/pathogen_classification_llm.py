import json
import logging
import os
from typing import Any, Dict, List

import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions

# Feature flag for testing - limits processing to 1 batch
TESTING_MODE = os.getenv("LLM_TESTING_MODE", "false").lower() == "true"


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    required_resource_keys={"openai_client"},
    description="Uses OpenAI LLM to classify positive pathogen detections as true/false positives with actionable recommendations",
)
def pathogen_classification_llm(
    context: AssetExecutionContext,
    positive_detection_asset: pd.DataFrame,
    known_pathogen_asset: pd.DataFrame,
) -> pd.DataFrame:
    """
    Analyzes positive pathogen detections using OpenAI to determine true/false positives.

    This asset enriches positive detections with full metrics from known_pathogen_asset,
    then uses OpenAI's GPT model to classify each detection based on the structured
    assessment prompt for viral pathogen detections in metagenomic sequencing data.

    Args:
        context: Dagster asset execution context
        positive_detection_asset: Positive pathogen detections
        known_pathogen_asset: Known pathogens with full detection metrics

    Returns:
        DataFrame with LLM classification results including confidence scores and recommendations
    """
    context.log.info(
        f"Starting LLM classification for {len(positive_detection_asset)} positive detections"
    )

    # Load the optimized prompt for better efficiency
    # Use original prompt if optimized version doesn't exist
    optimized_prompt_path = os.path.join(os.path.dirname(__file__), "..", "prompt_optimized.txt")
    original_prompt_path = os.path.join(os.path.dirname(__file__), "..", "prompt.txt")

    prompt_path = optimized_prompt_path if os.path.exists(optimized_prompt_path) else original_prompt_path
    with open(prompt_path, "r") as f:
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

    # Group detections by pathogen name for more intelligent batching
    # This helps the LLM analyze similar pathogens together for better context
    grouped_data = enriched_data.groupby('name', group_keys=False)

    # Process detections in intelligent batches
    batch_size = 10  # Can be adjusted based on token limits
    results = []
    batch_counter = 0
    total_detections = len(enriched_data)

    # Collect all groups and sort by group size (process larger groups first)
    pathogen_groups = [(name, group) for name, group in grouped_data]
    pathogen_groups.sort(key=lambda x: len(x[1]), reverse=True)

    # Build batches intelligently
    current_batch = []
    current_batch_pathogens = []

    for pathogen_name, pathogen_group in pathogen_groups:
        # Sort samples within each pathogen group by RPM (highest first)
        pathogen_sorted = pathogen_group.sort_values('nt_rpm', ascending=False)

        for idx, row in pathogen_sorted.iterrows():
            current_batch.append(row)
            current_batch_pathogens.append(pathogen_name)

            # Process batch when it reaches the size limit
            if len(current_batch) >= batch_size:
                if TESTING_MODE and batch_counter >= 1:
                    context.log.info("Testing mode enabled - stopping after 1 batch")
                    break

                batch_df = pd.DataFrame(current_batch)
                batch_counter += 1
                unique_pathogens = len(set(current_batch_pathogens))
                context.log.info(
                    f"Processing batch {batch_counter} ({len(batch_df)} detections, "
                    f"{unique_pathogens} unique pathogens)"
                )

                # Process this batch
                batch_results = process_batch(
                    context, batch_df, system_prompt, batch_counter
                )
                results.extend(batch_results)

                # Reset for next batch
                current_batch = []
                current_batch_pathogens = []

        if TESTING_MODE and batch_counter >= 1:
            break

    # Process any remaining detections in the last batch
    if current_batch and (not TESTING_MODE or batch_counter < 1):
        batch_df = pd.DataFrame(current_batch)
        batch_counter += 1
        unique_pathogens = len(set(current_batch_pathogens))
        context.log.info(
            f"Processing final batch {batch_counter} ({len(batch_df)} detections, "
            f"{unique_pathogens} unique pathogens)"
        )
        batch_results = process_batch(context, batch_df, system_prompt, batch_counter)
        results.extend(batch_results)

    # Create results dataframe
    results_df = pd.DataFrame(results)

    # Log summary statistics
    context.log.info(
        f"Classification complete. Processed {len(results_df)} detections in {batch_counter} API calls"
    )
    if batch_counter > 0:
        context.log.info(
            f"Average detections per API call: {len(results_df)/batch_counter:.1f}"
        )

    if not results_df.empty:
        call_counts = results_df["final_call"].value_counts()
        context.log.info("Classification summary:")
        for call, count in call_counts.items():
            context.log.info(f"  {call}: {count} ({count/len(results_df)*100:.1f}%)")

        # Log high-risk detections
        high_risk = results_df[results_df["risk_level"] == "high"]
        if not high_risk.empty:
            context.log.info(
                f"High-risk detections requiring immediate attention: {len(high_risk)}"
            )
            for _, row in high_risk.iterrows():
                context.log.info(
                    f"  - {row['taxon']} in {row['sample_name']}: {row['action_required']}"
                )

    return results_df


def process_batch(
    context: AssetExecutionContext,
    batch: pd.DataFrame,
    system_prompt: str,
    batch_num: int
) -> List[Dict[str, Any]]:
    """Process a single batch of detections through the LLM."""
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
        # Call OpenAI API with batch
        context.log.info(f"Analyzing batch with {len(batch_data)} detections")

        # Only log verbose details in debug mode
        if context.log.isEnabledFor(logging.DEBUG):
            context.log.debug(
                f"System prompt (first 200 chars): {system_prompt[:200]}..."
            )
            context.log.debug(
                f"Batch data being analyzed: {json.dumps(batch_data, indent=2)}"
            )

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
                        f"No analysis result for detection {j+1} in batch"
                    )
                    analysis = {
                        "FinalCall": "Error",
                        "Rationale": "No analysis returned",
                    }

                # Helper function to safely convert to int
                def safe_int(value, default=0):
                    try:
                        return int(float(str(value))) if value is not None else default
                    except (ValueError, TypeError):
                        return default

                # Extract results from LLM response
                result = {
                    "sample_name": row["sample_name"],
                    "tax_id": row["tax_id"],
                    "taxon": analysis.get("Taxon", row["name"]),
                    "category": row["category"],
                    "final_call": analysis.get("FinalCall", "Ambiguous"),
                    "detection_confidence": safe_int(
                        analysis.get("Scores", {}).get("DetectionConfidence", 0)
                    ),
                    "pathogenic_potential": safe_int(
                        analysis.get("Scores", {}).get("PathogenicPotential", 0)
                    ),
                    "contamination_likelihood": safe_int(
                        analysis.get("Scores", {}).get("ContaminationLikelihood", 0)
                    ),
                    "contextual_relevance": safe_int(
                        analysis.get("Scores", {}).get("ContextualRelevance", 0)
                    ),
                    "rationale": analysis.get("Rationale", ""),
                    "virulence_genes": json.dumps(
                        analysis.get("VirulenceGenes", [])
                    ),
                    "alignment_quality": analysis.get(
                        "AlignmentQuality", "Unknown"
                    ),
                    "coverage_breadth": analysis.get("Coverage", {}).get(
                        "Breadth", "N/A"
                    ),
                    "coverage_depth": analysis.get("Coverage", {}).get(
                        "Depth", "N/A"
                    ),
                }

                # Determine action required based on scores and final call
                if result["final_call"] == "True Positive":
                    if result["pathogenic_potential"] >= 4:
                        result["action_required"] = (
                            "Immediate notification and investigation required"
                        )
                        result["risk_level"] = "high"
                    else:
                        result["action_required"] = (
                            "Monitor and investigate further"
                        )
                        result["risk_level"] = "medium"
                elif result["final_call"] == "Ambiguous":
                    result["action_required"] = (
                        "Additional sequencing or validation required"
                    )
                    result["risk_level"] = "low"
                else:  # False Positive
                    result["action_required"] = "No action required"
                    result["risk_level"] = "none"

                results.append(result)

            except Exception as e:
                context.log.error(
                    f"Error processing analysis result {j+1}: {str(e)}"
                )
                # Add failed result with error
                result = {
                    "sample_name": row["sample_name"],
                    "tax_id": row["tax_id"],
                    "taxon": row["name"],
                    "category": row["category"],
                    "final_call": "Error",
                    "detection_confidence": 0,
                    "pathogenic_potential": 0,
                    "contamination_likelihood": 0,
                    "contextual_relevance": 0,
                    "rationale": f"Error processing result: {str(e)}",
                    "virulence_genes": "[]",
                    "alignment_quality": "Unknown",
                    "coverage_breadth": "N/A",
                    "coverage_depth": "N/A",
                    "action_required": "Manual review required",
                    "risk_level": "unknown",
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
                "detection_confidence": 0,
                "pathogenic_potential": 0,
                "contamination_likelihood": 0,
                "contextual_relevance": 0,
                "rationale": f"Batch processing error: {str(e)}",
                "virulence_genes": "[]",
                "alignment_quality": "Unknown",
                "coverage_breadth": "N/A",
                "coverage_depth": "N/A",
                "action_required": "Manual review required",
                "risk_level": "unknown",
            }
            results.append(result)

    return results
