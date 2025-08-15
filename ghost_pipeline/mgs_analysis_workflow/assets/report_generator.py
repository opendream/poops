import logging
import os
import pandas as pd
import jinja2
from typing import Dict, List, Any, Optional, Tuple
from collections import defaultdict
from datetime import datetime
import uuid
import subprocess
import json
from dotenv import load_dotenv
from dagster import AssetExecutionContext, asset, Output, MetadataValue

from ..partitions import batch_partitions
from ..resources.openai_resource import OpenAIResource

# Load environment variables
load_dotenv()

# Feature flags for testing
SKIP_REPORT_GENERATION = os.getenv("SKIP_REPORT_GENERATION", "false").lower() == "true"

@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",  # Using existing CSV IO manager for simplicity
    description="Generates a markdown report from AI decision results and converts to PDF",
    required_resource_keys={"openai_client", "report_config", "output_data_location"}
)
def report_generator(
    context: AssetExecutionContext,
    ai_decision_known: pd.DataFrame,
    ai_decision_unknown: pd.DataFrame,
) -> pd.DataFrame:
    """
    Generates a comprehensive markdown report from AI decision results and converts to PDF.

    This asset performs the following:
    1. Merges Known Pathogen (ai_decision_known) and Unknown Pathogen (ai_decision_unknown) results
    2. Processes combined AI decision data into a structured format
    3. Uses OpenAI's LLM to generate expert content for the report sections
    4. Renders a Markdown report using a template with the LLM-generated content
    5. Converts the Markdown to PDF using pandoc (with fallback options)
    6. Returns metadata about the generated reports

    If the LLM generation fails, it falls back to template-based generation.

    Args:
        context: Dagster execution context
        ai_decision_known: DataFrame with Known Pathogen AI decision results (CZID hits)
        ai_decision_unknown: DataFrame with Unknown Pathogen AI decision results (BLAST hits)

    Returns:
        DataFrame with report metadata including file paths
    """
    # Check if report generation should be skipped
    if SKIP_REPORT_GENERATION:
        context.log.info("SKIP_REPORT_GENERATION is True - skipping report generation")
        
        # Return a minimal metadata DataFrame to satisfy downstream dependencies
        metadata_columns = [
            'batch_id', 'report_type', 'report_path', 'generation_date', 'sample_count', 
            'detected_pathogens', 'md5_hash', 'file_size_bytes'
        ]
        metadata_df = pd.DataFrame(columns=metadata_columns)
        metadata_df.loc[0] = [
            context.partition_key, 'markdown', 'skipped', 
            datetime.now().strftime('%Y-%m-%d %H:%M:%S'), 0, 0, 'skipped', 0
        ]
        return metadata_df

    # Handle empty input
    known_pathogen_count = len(ai_decision_known) if ai_decision_known is not None and not ai_decision_known.empty else 0
    unknown_pathogen_count = len(ai_decision_unknown) if ai_decision_unknown is not None and not ai_decision_unknown.empty else 0

    context.log.info(f"Known Pathogen (CZID) results: {known_pathogen_count}")
    context.log.info(f"Unknown Pathogen (BLAST) results: {unknown_pathogen_count}")

    # Merge the two dataframes, adding source flags
    merged_df = merge_pathogen_results(ai_decision_known, ai_decision_unknown, context)

    if merged_df.empty:
        context.log.warning("No pathogen data available from either source. Generating empty report.")

    batch_id = context.partition_key

    output_dir, reports_dir = get_output_directory(context)

    context.log.info(f"Generating report for batch {batch_id} with {len(merged_df)} total entries")

    # Process the merged data for the report
    processed_data = process_decision_data(merged_df, batch_id)

    # Load the report generator prompt
    report_prompt = load_prompt_from_file(context, "report_generator_prompt")

    # Format the data for the LLM
    llm_input_data = format_data_for_llm(processed_data)

    context.log.info("Generating report content using LLM")

    # Use OpenAI to generate the report content
    openai_client = context.resources.openai_client

    try:
        markdown_content = generate_report_with_llm(
            openai_client=openai_client,
            system_prompt=report_prompt,
            report_data=llm_input_data,
            context=context
        )
    except Exception as e:
        context.log.error(f"Error generating report with LLM: {str(e)}")
        context.log.info("Falling back to template-based report generation")

        # Fall back to template-based generation if LLM fails
        template_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "templates",
            "ghost_report_template.md"
        )

        context.log.info(f"Looking for template at: {template_path}")

        if not os.path.exists(template_path):
            context.log.error(f"Could not find template at {template_path}")
            raise FileNotFoundError(f"Template not found: {template_path}")

        with open(template_path, 'r') as f:
            template_content = f.read()

        # Render the template with Jinja2 as fallback
        markdown_content = render_markdown_template(template_content, processed_data)

    # Generate output file paths
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    md_output_file = os.path.join(reports_dir, f"batch_{batch_id}_report_{timestamp}.md")
    pdf_output_file = os.path.join(reports_dir, f"batch_{batch_id}_report_{timestamp}.pdf")

    # Write markdown to file
    with open(md_output_file, 'w') as f:
        f.write(markdown_content)

    context.log.info(f"Markdown report generated: {md_output_file}")

    # Convert markdown to PDF using pandoc
    try:
        context.log.info(f"Converting markdown to PDF using pandoc...")

        # Check if pandoc is installed
        try:
            pandoc_version = subprocess.run(
                ["pandoc", "--version"],
                capture_output=True,
                text=True,
                check=True
            )
            context.log.info(f"Using pandoc: {pandoc_version.stdout.splitlines()[0]}")
        except (subprocess.SubprocessError, FileNotFoundError):
            context.log.error("Pandoc not found in PATH. Please install pandoc.")
            context.log.info("Installation on macOS: brew install pandoc")
            context.log.info("Installation on Linux: apt-get install pandoc or equivalent")
            raise FileNotFoundError("Pandoc executable not found")

        # Only use xelatex from MacTeX for PDF generation
        context.log.info(f"Generating PDF with XeLaTeX (MacTeX)...")

        pdf_generated = False
        last_error = None

        try:
            # Get font configuration from resource
            report_config = context.resources.report_config
            main_font = report_config.main_font
            mono_font = report_config.mono_font
            font_size = report_config.font_size

            context.log.info(f"Using fonts - Main: {main_font}, Mono: {mono_font}, Size: {font_size}pt")

            process = subprocess.run([
                "pandoc",
                md_output_file,
                "-o", pdf_output_file,
                "--pdf-engine=xelatex",
                "-V", "geometry:margin=1in",
                "-V", f"mainfont:{main_font}",
                "-V", f"monofont:{mono_font}",
                "-V", f"fontsize:{font_size}pt"
            ], capture_output=True, text=True, check=False)

            if process.returncode == 0:
                context.log.info("PDF generated successfully with XeLaTeX")
                pdf_generated = True
            else:
                error_msg = process.stderr.strip() if process.stderr else f"Exit code: {process.returncode}"
                context.log.warning(f"XeLaTeX failed: {error_msg}")
                last_error = f"Error with XeLaTeX: {error_msg}"

                # Check for common issues with XeLaTeX
                if "not found" in error_msg.lower() or "executable" in error_msg.lower():
                    context.log.info("XeLaTeX not found. Please install MacTeX with: brew install --cask mactex")
                elif "missing" in error_msg.lower() and "file" in error_msg.lower():
                    context.log.info("XeLaTeX is missing required files. Try reconfiguring your MacTeX installation:")
                    context.log.info("  1. Reinstall with: brew install --cask mactex")
                    context.log.info("  2. Ensure it's in your PATH: echo $PATH")
        except Exception as e:
            context.log.warning(f"Error trying XeLaTeX: {str(e)}")
            last_error = str(e)

        if not pdf_generated:
            # Final fallback - just copy the markdown file with a .pdf extension as a placeholder
            # User will need to manually convert later
            context.log.warning("All PDF engines failed. Creating a placeholder PDF file.")
            context.log.error(f"Last error encountered: {last_error}")
            context.log.info(f"To generate PDF manually, run: pandoc {md_output_file} -o {pdf_output_file}")

            # Copy markdown content to a placeholder file with .pdf extension
            with open(pdf_output_file, 'w') as f:
                f.write("PDF GENERATION FAILED - SEE MARKDOWN FILE\n\n")
                f.write(f"To generate PDF manually:\n1. Install pandoc and a PDF engine like XeLaTeX\n")
                f.write(f"2. Run: pandoc {md_output_file} -o {pdf_output_file} --pdf-engine=xelatex\n\n")
                f.write("====== REPORT CONTENT (MARKDOWN) ======\n\n")
                f.write(markdown_content)

            context.log.info(f"Created placeholder PDF file with instructions: {pdf_output_file}")
            pdf_generated = False
        else:
            context.log.info(f"PDF report generated: {pdf_output_file}")
            pdf_generated = True

    except Exception as e:
        context.log.error(f"Failed to generate PDF: {str(e)}")
        context.log.info("Please ensure pandoc is installed:")
        context.log.info("  macOS: brew install pandoc")
        context.log.info("  Linux: apt-get install pandoc or equivalent")
        context.log.info("Additionally, please install MacTeX (which includes XeLaTeX):")
        context.log.info("  macOS: brew install --cask mactex")
        context.log.info("  Linux: apt-get install texlive")
        context.log.info("The markdown report is still available for viewing")
        pdf_generated = False

    # Create output DataFrame for batch_csv_io_manager compatibility
    result_df = pd.DataFrame([{
        "report_batch_id": batch_id,
        "markdown_path": md_output_file,
        "pdf_path": pdf_output_file if pdf_generated else "PDF generation failed",
        "sample_count": processed_data["total_samples"],
        "positive_detections": processed_data["positive_detections"],
        "generation_timestamp": datetime.now().isoformat(),
        "analysis_id": processed_data["analysis_id"]
    }])

    # Add metadata to asset
    context.add_output_metadata({
        "markdown_path": MetadataValue.path(md_output_file),
        "pdf_path": MetadataValue.path(pdf_output_file) if pdf_generated else MetadataValue.text("PDF generation failed"),
        "sample_count": MetadataValue.int(processed_data["total_samples"]),
        "positive_detections": MetadataValue.int(processed_data["positive_detections"]),
        "markdown_preview": MetadataValue.md(f"[View Markdown Report]({md_output_file})"),
        "pdf_preview": MetadataValue.md(f"[View PDF Report]({pdf_output_file})") if pdf_generated else MetadataValue.md("PDF generation failed")
    })

    return result_df


def merge_pathogen_results(
    known_df: pd.DataFrame,
    unknown_df: pd.DataFrame,
    context: AssetExecutionContext
) -> pd.DataFrame:
    """
    Merge Known Pathogen (CZID) and Unknown Pathogen (BLAST) results.

    Args:
        known_df: DataFrame with Known Pathogen AI decision results
        unknown_df: DataFrame with Unknown Pathogen AI decision results
        context: Dagster execution context

    Returns:
        Merged DataFrame with source flags added
    """
    # Initialize empty lists to collect data
    merged_data = []

    # Process Known Pathogen data (CZID hits)
    if known_df is not None and not known_df.empty:
        known_copy = known_df.copy()
        known_copy['detection_source'] = 'CZID hit'
        known_copy['workflow_type'] = 'Known Pathogen'

        # Rename columns from ai_decision to match expected format
        if 'final_call' in known_copy.columns:
            known_copy['detection_call'] = known_copy['final_call']
        if 'taxon' in known_copy.columns and 'species_identification' not in known_copy.columns:
            known_copy['species_identification'] = known_copy['taxon']

        merged_data.append(known_copy)
        context.log.info(f"Added {len(known_copy)} Known Pathogen (CZID) results")

    # Process Unknown Pathogen data (BLAST hits)
    if unknown_df is not None and not unknown_df.empty:
        unknown_copy = unknown_df.copy()
        unknown_copy['detection_source'] = 'BLAST hit'
        unknown_copy['workflow_type'] = 'Unknown Pathogen'

        # Ensure consistent column naming
        if 'species_identification' not in unknown_copy.columns and 'blast_species' in unknown_copy.columns:
            unknown_copy['species_identification'] = unknown_copy['blast_species']
        if 'taxon' not in unknown_copy.columns and 'blast_species' in unknown_copy.columns:
            unknown_copy['taxon'] = unknown_copy['blast_species']

        merged_data.append(unknown_copy)
        context.log.info(f"Added {len(unknown_copy)} Unknown Pathogen (BLAST) results")

    # Combine all data
    if merged_data:
        merged_df = pd.concat(merged_data, ignore_index=True)

        # Deduplicate if same pathogen detected in both workflows
        # Keep the detection with higher confidence or from Known Pathogen workflow
        if 'sample_name' in merged_df.columns and 'species_identification' in merged_df.columns:
            # Sort to prioritize Known Pathogen results and higher confidence
            merged_df['workflow_priority'] = merged_df['workflow_type'].map({
                'Known Pathogen': 1,
                'Unknown Pathogen': 2
            }).fillna(3)

            # Sort by sample, species, workflow priority, and confidence
            merged_df = merged_df.sort_values(
                ['sample_name', 'species_identification', 'workflow_priority'],
                ascending=[True, True, True]
            )

            # Check for duplicates
            duplicate_mask = merged_df.duplicated(
                subset=['sample_name', 'species_identification'],
                keep='first'
            )

            if duplicate_mask.sum() > 0:
                context.log.info(f"Found {duplicate_mask.sum()} duplicate detections between workflows")
                # Log examples of duplicates
                duplicates = merged_df[duplicate_mask].head(3)
                for _, dup in duplicates.iterrows():
                    context.log.info(
                        f"  Duplicate: {dup['sample_name']} - {dup['species_identification']} "
                        f"(keeping {dup['workflow_type']} result)"
                    )

                # Remove duplicates, keeping first (higher priority)
                merged_df = merged_df[~duplicate_mask]

            # Drop the temporary priority column
            merged_df = merged_df.drop('workflow_priority', axis=1)

        context.log.info(f"Final merged dataset: {len(merged_df)} unique detections")

        # Log detection source distribution
        if 'detection_source' in merged_df.columns:
            source_counts = merged_df['detection_source'].value_counts()
            context.log.info("Detection source distribution:")
            for source, count in source_counts.items():
                context.log.info(f"  {source}: {count} ({count/len(merged_df)*100:.1f}%)")
    else:
        merged_df = pd.DataFrame()
        context.log.warning("No data to merge from either workflow")

    return merged_df


def process_decision_data(df: pd.DataFrame, batch_id: str) -> Dict[str, Any]:
    """
    Process AI decision data into a structured format for the report.
    This creates a standardized data structure for both template-based rendering
    and LLM-based report generation.

    Args:
        df: DataFrame containing AI decision results
        batch_id: Batch identifier

    Returns:
        Dictionary with processed data for the markdown template
    """
    # Convert to dictionary for easier processing
    df_dict = df.to_dict('records')

    # Group by sample
    samples = defaultdict(list)
    for row in df_dict:
        samples[row['sample_name']].append(row)

    # Process each sample
    processed_samples = []
    positive_detections = 0
    samples_with_detections = 0

    # Track confidence levels
    high_confidence = 0
    moderate_confidence = 0
    low_confidence = 0  # For False Positive cases
    ambiguous_detections = 0

    # Track pathogen occurrences
    pathogen_counts = defaultdict(int)
    sample_pathogen_counts = defaultdict(int)

    # Track detection sources
    czid_hit_count = 0
    blast_hit_count = 0

    for sample_name, detections in samples.items():
        # Group by genus
        genus_groups = defaultdict(list)
        sample_true_positives = 0

        for detection in detections:
            # Extract genus from taxon name
            taxon_parts = detection['taxon'].split()
            genus = taxon_parts[0] if taxon_parts else "Unknown"

            # Add genus to detection data
            detection['genus'] = genus
            genus_groups[genus].append(detection)

            # Get the detection call - handle both field names
            detection_result = detection.get('final_call') or detection.get('detection_call', 'Unknown')

            # Also ensure final_call is set for backward compatibility
            if 'final_call' not in detection:
                detection['final_call'] = detection_result

            # Count true positives and confidence levels
            if detection_result == 'True Positive':  # Only count True Positive
                sample_true_positives += 1
                high_confidence += 1
                positive_detections += 1
                pathogen_counts[detection['taxon']] += 1

                # Count detection sources
                detection_source = detection.get('detection_source', 'CZID hit')
                if detection_source == 'CZID hit':
                    czid_hit_count += 1
                elif detection_source == 'BLAST hit':
                    blast_hit_count += 1
            elif detection_result == 'Ambiguous':
                ambiguous_detections += 1
            elif detection_result in ['False Positive', 'Likely False Positive']:
                low_confidence += 1
            else:  # Other cases like Likely True Positive would be moderate
                moderate_confidence += 1

        if sample_true_positives > 0:
            samples_with_detections += 1
            sample_pathogen_counts[sample_name] = sample_true_positives

        # Prepare genus groups list
        genus_list = []
        for genus, genus_detections in genus_groups.items():
            genus_list.append({
                'name': genus,
                'pathogens': sorted(genus_detections,
                                   key=lambda x: confidence_score(x['final_call']),
                                   reverse=True)
            })

        # Find top pathogen for this sample
        top_pathogen = "None"
        top_confidence = "None"
        if genus_list and genus_list[0]['pathogens']:
            top_path = genus_list[0]['pathogens'][0]
            top_pathogen = top_path['taxon']
            top_confidence = top_path['final_call']

        # Add to processed samples list
        processed_samples.append({
            'name': sample_name,
            'groups': genus_list,
            'total_detections': len(detections),
            'top_pathogen': top_pathogen,
            'top_confidence': top_confidence,
            'clinical_relevance': get_clinical_relevance(genus_list)
        })

    # Sort samples by detection count (most detections first)
    processed_samples.sort(key=lambda x: x['total_detections'], reverse=True)

    # Get top pathogen overall
    top_pathogen = "None"
    top_pathogen_count = 0
    if pathogen_counts:
        top_pathogen, top_pathogen_count = max(pathogen_counts.items(), key=lambda x: x[1])

    # Count samples with multiple hits
    multi_pathogen_samples = sum(1 for count in sample_pathogen_counts.values() if count > 1)

    # Get unique pathogen categories
    pathogen_categories = set()
    for row in df_dict:
        if row.get('category'):
            # Convert to string to ensure consistent data type
            pathogen_categories.add(str(row['category']))

    # Calculate percentages
    total_confidence = high_confidence + moderate_confidence + low_confidence + ambiguous_detections
    high_pct = (high_confidence / total_confidence * 100) if total_confidence > 0 else 0
    moderate_pct = (moderate_confidence / total_confidence * 100) if total_confidence > 0 else 0
    low_pct = (low_confidence / total_confidence * 100) if total_confidence > 0 else 0
    ambiguous_pct = (ambiguous_detections / total_confidence * 100) if total_confidence > 0 else 0

    # Calculate alignment quality distribution (categorical values)
    alignment_quality_counts = {}
    for row in df_dict:
        alignment_val = row.get('alignment_quality', 'Unknown')
        if alignment_val:
            # Convert to string to ensure consistent data type
            alignment_quality_counts[str(alignment_val)] = alignment_quality_counts.get(str(alignment_val), 0) + 1

    # Get the most common alignment quality
    if alignment_quality_counts:
        avg_alignment_quality = max(alignment_quality_counts.items(), key=lambda x: x[1])[0]
    else:
        avg_alignment_quality = "Unknown"

    # Format pathogen categories
    print("Pathogen detections: {}".format(pathogen_categories))
    pathogen_categories_text = ", ".join(sorted(pathogen_categories)) if pathogen_categories else "None"

    # Generate unique analysis ID
    analysis_id = str(uuid.uuid4())

    # Calculate the top 5 pathogens across all samples
    try:
        top_pathogens = calculate_top_pathogens(processed_samples, df_dict)
        print(f"Successfully calculated {len(top_pathogens)} top pathogens")
    except Exception as e:
        print(f"Error calculating top pathogens: {str(e)}")
        import traceback
        traceback.print_exc()
        # Provide a default empty list if calculation fails
        top_pathogens = []

    # Create basic findings for use in both LLM and template approaches
    return {
        'batch_id': batch_id,
        'analysis_date': datetime.now().strftime("%Y-%m-%d"),
        'total_samples': len(samples),
        'samples': processed_samples,
        'positive_detections': positive_detections,
        'samples_with_detections': samples_with_detections,
        'pathogen_categories': pathogen_categories_text,
        'high_confidence': high_confidence,
        'moderate_confidence': moderate_confidence,
        'low_confidence': low_confidence,
        'ambiguous_detections': ambiguous_detections,
        'top_pathogen': top_pathogen,
        'top_pathogen_count': top_pathogen_count,
        'multi_pathogen_samples': multi_pathogen_samples,
        'no_detection_samples': len(samples) - samples_with_detections,
        'avg_alignment_quality': avg_alignment_quality,
        'high_confidence_count': high_confidence,
        'moderate_confidence_count': moderate_confidence,
        'low_confidence_count': low_confidence,
        'ambiguous_confidence_count': ambiguous_detections,
        'high_pct': f"{high_pct:.1f}",
        'moderate_pct': f"{moderate_pct:.1f}",
        'low_pct': f"{low_pct:.1f}",
        'ambiguous_pct': f"{ambiguous_pct:.1f}",
        'report_datetime': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        'analysis_id': analysis_id,

        # Metadata fields
        'platform': "Illumina",
        'classifier_model': "LLM-enhanced",
        'databases': "NCBI nr/nt",
        'pipeline_description': "Next-generation metagenomic sequencing pipeline",
        'analyst_name': "Ghost LLM",
        'support_contact': "support@ghostbio.tech",
        'contamination_controls': "Standard water controls",
        'positive_controls': "Reference strains",
        'negative_controls': "No-template controls",

        # These fields will be enhanced/replaced by LLM content
        'high_risk_samples': get_high_risk_samples(processed_samples),
        'high_risk_reason': get_high_risk_reason(processed_samples),
        'high_risk_action': get_high_risk_action(processed_samples),
        'confirmatory_targets': get_confirmatory_targets(processed_samples),
        'confirmatory_method': "PCR or targeted sequencing",
        'confirmatory_priority': "High for true positives",
        'ambiguous_sample_list': get_ambiguous_samples(processed_samples),
        'ambiguous_suggestions': "Additional sequencing with higher depth",
        'contamination_note': get_contamination_note(processed_samples),

        # Top pathogens for simplified reporting
        'top_pathogens': top_pathogens,

        # Detection source counts
        'czid_hit_count': czid_hit_count,
        'blast_hit_count': blast_hit_count,
    }


def confidence_score(confidence_level: str) -> int:
    """Map confidence level to numeric score for sorting."""
    mapping = {
        'Likely True Positive': 3,
        'True Positive': 3,  # Added for compatibility
        'Ambiguous': 2,
        'Likely False Positive': 1,
        'False Positive': 1,  # Added for compatibility
        'Error': 0
    }
    return mapping.get(confidence_level, 0)


def get_clinical_relevance(genus_groups: List[Dict]) -> str:
    """Determine clinical relevance based on detections."""
    has_true_positive = False

    for genus in genus_groups:
        for pathogen in genus['pathogens']:
            if pathogen['final_call'] == 'True Positive':
                if pathogen.get('priority_pathogen') == 'Yes':
                    return "High"
                has_true_positive = True

    return "Moderate" if has_true_positive else "Low"


def get_high_risk_samples(samples: List[Dict]) -> str:
    """Identify high risk samples."""
    high_risk = []

    for sample in samples:
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                if (pathogen['final_call'] == 'True Positive' and
                    pathogen.get('priority_pathogen') == 'Yes'):
                    high_risk.append(sample['name'])
                    break
            if sample['name'] in high_risk:
                break

    if high_risk:
        return ", ".join(high_risk)
    return "None identified"


def get_high_risk_reason(samples: List[Dict]) -> str:
    """Get reason for high risk designation."""
    for sample in samples:
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                if (pathogen['final_call'] == 'True Positive' and
                    pathogen.get('priority_pathogen') == 'Yes'):
                    return f"Detection of {pathogen['taxon']} with high confidence"

    return "No high risk pathogens detected"


def get_high_risk_action(samples: List[Dict]) -> str:
    """Get recommended action for high risk samples."""
    has_high_risk = False

    for sample in samples:
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                if (pathogen['final_call'] == 'True Positive' and
                    pathogen.get('priority_pathogen') == 'Yes'):
                    has_high_risk = True
                    break
            if has_high_risk:
                break
        if has_high_risk:
            break

    if has_high_risk:
        return "Immediate confirmatory testing and notification of relevant authorities"
    return "No immediate action required"


def get_confirmatory_targets(samples: List[Dict]) -> str:
    """Get targets for confirmatory testing."""
    targets = set()

    for sample in samples:
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                if pathogen['final_call'] == 'True Positive':
                    targets.add(pathogen['taxon'])

    if targets:
        return ", ".join(sorted(targets))
    return "None recommended"


def get_ambiguous_samples(samples: List[Dict]) -> str:
    """Get list of samples with ambiguous results."""
    ambiguous = []

    for sample in samples:
        has_ambiguous = False
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                if pathogen['final_call'] == 'Ambiguous':
                    has_ambiguous = True
                    break
            if has_ambiguous:
                break
        if has_ambiguous:
            ambiguous.append(sample['name'])

    if ambiguous:
        return ", ".join(ambiguous)
    return "None"


def get_contamination_note(samples: List[Dict]) -> str:
    """Get note about potential contamination."""
    for sample in samples:
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                if (pathogen.get('contamination_check') == 'Failed' and
                    pathogen['final_call'] != 'False Positive'):
                    return "Some detections may be affected by contamination. Review water controls."

    return "No significant contamination concerns identified."


# Note: These helper functions have been removed as they're now handled by the LLM


# Note: This function has been removed since LLM now generates comprehensive recommendations


def render_markdown_template(template_content: str, data: Dict[str, Any]) -> str:
    """
    Render the markdown template with the processed data.

    Args:
        template_content: Markdown template content
        data: Processed data dictionary

    Returns:
        Rendered markdown content
    """
    # Create Jinja2 environment
    env = jinja2.Environment(
        loader=jinja2.BaseLoader(),
        autoescape=False  # No HTML escaping for markdown
    )

    # Create template
    template = env.from_string(template_content)

    # Render template with data
    return template.render(**data)


def get_output_directory(context: AssetExecutionContext) -> Tuple[str, str]:
    """
    Get the output directory from environment variables with proper fallbacks.
    Also incorporates the unique run folder when available from resources.

    Args:
        context: Dagster execution context for logging

    Returns:
        A tuple of (output_dir, reports_dir) paths
    """
    # Get reports directory from environment variable with fallback
    base_reports_dir = os.environ.get("MGS_REPORTS_DIR")
    if not base_reports_dir:
        context.log.warning("MGS_REPORTS_DIR environment variable not set. Using default './reports' directory.")
        base_reports_dir = "./reports"
        
    # Check if the output_data_location resource is available to get the run folder
    run_folder = None
    try:
        # Try to get the run_id from the output_data_location resource if available
        if hasattr(context.resources, 'output_data_location') and hasattr(context.resources.output_data_location, 'run_id'):
            run_folder = context.resources.output_data_location.run_id
            context.log.info(f"Using run folder from resource: {run_folder}")
    except Exception as e:
        context.log.warning(f"Could not access run_id from output_data_location resource: {str(e)}")
    
    # If we have a run folder, use it; otherwise, use a datetime-based one
    if not run_folder:
        # Generate a run folder based on current timestamp if not available from resource
        date_str = datetime.now().strftime("%Y%m%d")
        import uuid
        unique_id = str(uuid.uuid4())[:8]  # Use first 8 chars of UUID
        run_folder = f"run_{date_str}_{unique_id}"
        context.log.info(f"Generated new run folder: {run_folder}")
        
    # Construct the full reports directory path with the run folder
    reports_dir = os.path.join(base_reports_dir, run_folder)
    context.log.info(f"Using reports directory: {reports_dir}")

    # Create the reports directory if it doesn't exist
    os.makedirs(reports_dir, exist_ok=True)

    # Return both the reports dir and its parent (base reports dir) as the output dir
    output_dir = base_reports_dir
    
    return output_dir, reports_dir


def load_prompt_from_file(context: AssetExecutionContext, prompt_name: str) -> str:
    """
    Load a prompt from a file in the prompts directory.

    Args:
        context: Dagster execution context for logging
        prompt_name: Name of the prompt file without extension

    Returns:
        The prompt content as a string
    """
    prompt_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "prompts",
        f"{prompt_name}.txt"
    )

    context.log.info(f"Loading prompt from {prompt_path}")

    if not os.path.exists(prompt_path):
        context.log.error(f"Could not find prompt at {prompt_path}")
        raise FileNotFoundError(f"Prompt not found: {prompt_path}")

    with open(prompt_path, 'r') as f:
        return f.read()


def format_data_for_llm(data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Format the processed data for the LLM, simplifying complex structures
    and ensuring it's suitable for JSON serialization.

    Args:
        data: The processed data dictionary

    Returns:
        A simplified dictionary suitable for LLM input
    """
    # Create a simplified data structure for the LLM
    # We need to convert complex objects to simple types for JSON serialization
    result = {
        # Basic batch information
        "batch_id": data["batch_id"],
        "analysis_date": data["analysis_date"],
        "total_samples": data["total_samples"],

        # Detection statistics
        "positive_detections": data["positive_detections"],
        "samples_with_detections": data["samples_with_detections"],
        "pathogen_categories": data["pathogen_categories"],
        "high_confidence": data["high_confidence"],
        "moderate_confidence": data["moderate_confidence"],
        "low_confidence": data["low_confidence"],
        "ambiguous_detections": data["ambiguous_detections"],
        "top_pathogen": data["top_pathogen"],
        "top_pathogen_count": data["top_pathogen_count"],
        "multi_pathogen_samples": data["multi_pathogen_samples"],
        "no_detection_samples": data["no_detection_samples"],
        "avg_alignment_quality": data["avg_alignment_quality"],

        # Confidence metrics
        "high_pct": data["high_pct"],
        "moderate_pct": data["moderate_pct"],
        "low_pct": data["low_pct"],
        "ambiguous_pct": data["ambiguous_pct"],

        # Metadata
        "report_datetime": data["report_datetime"],
        "analysis_id": data["analysis_id"],
        "platform": data["platform"],
        "classifier_model": data["classifier_model"],
        "databases": data["databases"],
        "pipeline_description": data["pipeline_description"],

        # Top pathogens data
        "top_pathogens": data["top_pathogens"],

        # Basic findings
        "high_risk_samples": data["high_risk_samples"],
        "high_risk_reason": data["high_risk_reason"],
        "high_risk_action": data["high_risk_action"],
        "confirmatory_targets": data["confirmatory_targets"],
        "confirmatory_method": data["confirmatory_method"],
        "ambiguous_sample_list": data["ambiguous_sample_list"],
        "ambiguous_suggestions": data["ambiguous_suggestions"],
        "contamination_note": data["contamination_note"],
    }

    # Process samples data, which is more complex
    sample_data = []
    for sample in data["samples"]:
        sample_entry = {
            "name": sample["name"],
            "total_detections": sample["total_detections"],
            "top_pathogen": sample["top_pathogen"],
            "top_confidence": sample["top_confidence"],
            "clinical_relevance": sample["clinical_relevance"],
            "genus_groups": []
        }

        # Process each genus group
        for group in sample["groups"]:
            group_entry = {
                "name": group["name"],
                "pathogens": []
            }

            # Process pathogens in this genus
            for pathogen in group["pathogens"]:
                # Convert pathogen data to string values for compatibility
                pathogen_entry = {
                    "taxon": pathogen.get("taxon", ""),
                    "tax_id": str(pathogen.get("tax_id", "")),
                    "final_call": pathogen.get("final_call", ""),
                    "alignment_quality": str(pathogen.get("alignment_quality", "")),
                    "rationale": pathogen.get("rationale", ""),
                    "priority_pathogen": pathogen.get("priority_pathogen", "No"),
                }
                group_entry["pathogens"].append(pathogen_entry)

            sample_entry["genus_groups"].append(group_entry)

        sample_data.append(sample_entry)

    result["detailed_samples"] = sample_data

    # Also include the original samples data for template compatibility
    result["samples"] = data["samples"]

    return result


def generate_report_with_llm(
    openai_client: OpenAIResource,
    system_prompt: str,
    report_data: Dict[str, Any],
    context: AssetExecutionContext
) -> str:
    """
    Generate a report using the OpenAI API.

    Args:
        openai_client: The OpenAI resource to use
        system_prompt: The system prompt to use
        report_data: Data to send to the LLM
        context: Dagster execution context for logging

    Returns:
        The generated report content as a string
    """
    # Read the template file
    template_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "templates",
        "ghost_report_template.md"
    )

    with open(template_path, 'r') as f:
        template_content = f.read()

    # Convert the data dictionary to a JSON string for the LLM
    data_json = json.dumps(report_data, indent=2)

    # Create the user message that includes both the data and instructions
    user_message = f"""
Here is the data for the pathogen detection report:
```json
{data_json}
```

You are to analyze this data and provide expert content for specific sections of our report template.
The template structure will be preserved, but you will generate insightful content for the designated sections.

The template uses Jinja2 syntax with variables like {{{{ variable_name }}}}. This is a Markdown document that will be 
converted to PDF. Your job is to provide analysis and insights that enhance the raw data.

Note that the report now shows only the top 5 pathogens detected across ALL samples, ranked by prevalence (number of samples they appear in).
This is NOT showing the top pathogens for each sample, but rather the most common pathogens found across the entire batch.
Please focus your analysis on these top pathogens, their prevalence across multiple samples, and their overall significance.

For the following specialized sections, provide detailed content:

1. `executive_summary`: A concise overview of the key findings (2-3 paragraphs), highlighting any critical results
   that need immediate attention. This appears at the top of the report.

2. `findings_insights`: Analysis of the detected pathogens and their significance. Explain patterns, notable detections,
   and what the confidence levels indicate about the reliability of the results.

3. `clinical_recommendations`: Specific clinical guidance based on the findings, including recommended follow-up actions,
   testing protocols, or precautionary measures. Focus on actionable advice.

4. `technical_assessment`: Expert assessment of the quality of the data and analysis, including any technical limitations
   or factors affecting interpretation.

5. `additional_insights`: Any other relevant observations or analysis not covered elsewhere that would be valuable
   to the report reader.

Your response should be a JSON object where:
- Each key is one of the section names above
- Each value is well-formatted Markdown content for that section
- Content should be detailed but concise (1-3 paragraphs per section)
- Include appropriate formatting like lists, bold text, etc. where helpful

Remember that the template already displays the raw data - your role is to provide expert interpretation and insights
that go beyond the numbers.

Your output must be valid JSON that can be parsed to populate the template.
"""

    context.log.info("Sending request to OpenAI to generate report content")

    try:
        # Create client from resource if needed
        client = openai_client.create_client()

        # Call the OpenAI API
        completion_params = {
            "model": openai_client.model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_message}
            ],
        }

        # All current OpenAI models use max_tokens
        completion_params["max_completion_tokens"] = 4000  # Token limit parameter

        response = client.chat.completions.create(**completion_params)

        # Extract the content from the response
        llm_content = response.choices[0].message.content

        # Try to parse the JSON response
        try:
            content_data = json.loads(llm_content)
            context.log.info("Successfully parsed LLM response as JSON")

            # Create Jinja2 environment
            env = jinja2.Environment(
                loader=jinja2.BaseLoader(),
                autoescape=False  # No HTML escaping for markdown
            )

            # Create template
            template = env.from_string(template_content)

            # Combine the LLM-generated content with our raw data for completeness
            # This ensures any template variables not addressed by the LLM still have values
            combined_data = {**report_data, **content_data}

            # Make sure samples data is available for the template
            # This is critical for the Per-Sample Pathogen Detection section
            if 'detailed_samples' in report_data and 'samples' not in combined_data:
                combined_data['samples'] = report_data['samples']

            # Render template with combined data
            return template.render(**combined_data)

        except json.JSONDecodeError:
            context.log.error("Failed to parse LLM response as JSON")
            context.log.info("Falling back to direct template rendering")

            # Fall back to direct template rendering with our data
            env = jinja2.Environment(
                loader=jinja2.BaseLoader(),
                autoescape=False
            )
            template = env.from_string(template_content)
            return template.render(**report_data)

    except Exception as e:
        context.log.error(f"Error calling OpenAI API: {str(e)}")
        raise


def calculate_top_pathogens(samples: List[Dict], df_dict: List[Dict], max_pathogens: int = 5) -> List[Dict]:
    """
    Calculate the top pathogens across all samples, based on occurrence and confidence.

    Args:
        samples: List of processed sample dictionaries
        df_dict: Original data dictionary from DataFrame
        max_pathogens: Maximum number of pathogens to return (default: 5)

    Returns:
        List of top pathogen dictionaries with occurrence and sample info
    """
    # Track all pathogens across samples
    pathogen_data = defaultdict(lambda: {
        'taxon': '',
        'samples': set(),
        'confidence_scores': [],
        'alignment_qualities': [],
        'priority': False
    })

    # Collect data for each pathogen across all samples
    for sample in samples:
        sample_name = sample['name']
        for group in sample['groups']:
            for pathogen in group['pathogens']:
                # Only include True Positive entries
                if pathogen['final_call'] == 'True Positive':
                    taxon = pathogen['taxon']
                    pathogen_data[taxon]['taxon'] = taxon
                    pathogen_data[taxon]['samples'].add(sample_name)
                    pathogen_data[taxon]['confidence_scores'].append(3)  # 3 for True Positive

                    # Extract alignment quality as categorical value
                    quality_val = pathogen.get('alignment_quality', 'Unknown')
                    if quality_val:
                        pathogen_data[taxon]['alignment_qualities'].append(quality_val)

                    # Check if it's a priority pathogen
                    if pathogen.get('priority_pathogen') == 'Yes':
                        pathogen_data[taxon]['priority'] = True

    # Convert to list and calculate averages
    result = []
    for taxon, data in pathogen_data.items():
        if not data['samples']:
            continue

        # Calculate most common alignment quality
        if data['alignment_qualities']:
            quality_counts = {}
            for quality in data['alignment_qualities']:
                quality_counts[quality] = quality_counts.get(quality, 0) + 1
            most_common_quality = max(quality_counts.items(), key=lambda x: x[1])[0]
        else:
            most_common_quality = "Unknown"

        result.append({
            'taxon': data['taxon'],
            'sample_count': len(data['samples']),
            'sample_list': ', '.join(sorted(data['samples'])),
            'confidence': 'True Positive',
            'avg_alignment_quality': most_common_quality,
            'priority_pathogen': 'Yes' if data['priority'] else 'No'
        })

    # Sort by number of samples (desc), then by priority (desc)
    result.sort(key=lambda x: (x['sample_count'], 1 if x['priority_pathogen'] == 'Yes' else 0), reverse=True)

    # Print debugging info
    print(f"Found {len(result)} unique pathogens across all samples")
    for i, p in enumerate(result[:max_pathogens]):
        print(f"Top {i+1}: {p['taxon']} in {p['sample_count']} samples")

    # Return top N pathogens
    return result[:max_pathogens]
