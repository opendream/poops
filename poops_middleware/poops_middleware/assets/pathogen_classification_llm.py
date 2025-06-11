import json
import os
from typing import Any, Dict, List

import pandas as pd
from dagster import AssetExecutionContext, asset

from ..partitions import batch_partitions
from .pathogen_classifier import pathogen_classifier_asset
from .positive_detection_asset import positive_detection_asset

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

    # Load the prompt
    prompt_path = os.path.join(os.path.dirname(__file__), "..", "prompt.txt")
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
        "library_prep",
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

    # Process detections in batches
    batch_size = 10
    results = []
    total_batches = (len(enriched_data) + batch_size - 1) // batch_size

    # Limit to 1 batch if in testing mode
    if TESTING_MODE:
        context.log.info("Testing mode enabled - limiting to 1 batch")
        total_batches = min(1, total_batches)
        max_items = batch_size
    else:
        max_items = len(enriched_data)

    for i in range(0, min(max_items, len(enriched_data)), batch_size):
        batch = enriched_data.iloc[i : i + batch_size]
        batch_num = i // batch_size + 1
        context.log.info(
            f"Processing batch {batch_num} of {total_batches} ({len(batch)} detections)"
        )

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

            # Log the system prompt (truncated for readability)
            context.log.info(
                f"System prompt (first 200 chars): {system_prompt[:200]}..."
            )

            # Log the batch data being sent
            context.log.info(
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

    # Create results dataframe
    results_df = pd.DataFrame(results)

    # Log summary statistics
    context.log.info(
        f"Classification complete. Processed {len(results_df)} detections in {total_batches} API calls"
    )
    context.log.info(
        f"Average detections per API call: {len(results_df)/total_batches:.1f}"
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
