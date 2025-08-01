import pandas as pd
from dagster import asset

from ..partitions import batch_partitions
from .combined_taxonomic_data import combined_taxonomic_data
from .sequencing_summary_metrics import sequencing_summary_metrics


@asset(partitions_def=batch_partitions, io_manager_key="batch_csv_io_manager")
def filtered_species_data(context, combined_taxonomic_data, sequencing_summary_metrics):
    """
    Filter merged taxonomic data for species-level results with quality and metadata criteria.
    Incorporates sequencing QC metrics to filter out low quality samples.
    """

    context.log.info("sample for sequencing summary metrics:")
    context.log.info(sequencing_summary_metrics.head())

    # Check if sequencing metrics are available
    if sequencing_summary_metrics.empty:
        context.log.warning(
            "No sequencing metrics available, falling back to original filtering"
        )

        # Fallback to original filtering if metrics are not available
        species_data = combined_taxonomic_data[
            (combined_taxonomic_data["tax_level"] == 1)
            & (
                (combined_taxonomic_data["nt_rpm"] >= 1)
                | (combined_taxonomic_data["nr_rpm"] >= 1)
                | (combined_taxonomic_data["nt_count"] >= 3)
            )
            & (combined_taxonomic_data["nt_alignment_length"] > 50)
            & (combined_taxonomic_data["is_phage"] == False)
        ]
    else:
        # Merge taxonomic data with QC metrics
        context.log.info(
            f"before Sequencing metrics columns: {sequencing_summary_metrics.columns.tolist()}"
        )
        context.log.info(
            f"before combined_taxonomic_data columns: {combined_taxonomic_data.columns.tolist()}"
        )

        merged_with_qc = pd.merge(
            combined_taxonomic_data,
            sequencing_summary_metrics[["sample_name", 
                                        "total_reads", 
                                        "water_control",
                                        "host_organism",
                                        "quality_control",
                                        "sample_type",
                                        "collection_date",
                                        "collection_location",
                                        "infection_class", 
                                        "sequencer",
                                        "Sample ID",    
                                        "passed_filters",
                                        "passed_filters_percent",
                                        "total_ercc_reads"]],
            left_on="sample_name",
            right_on="sample_name",
            how="left",
        )

        # Automatically convert columns to best possible dtypes
        merged_with_qc = merged_with_qc.convert_dtypes()

        # print the first row for debugging
        context.log.info(f"First row:\n{merged_with_qc.head(1).to_string(index=False)}")
    
        context.log.info(
            f"Merged taxonomic data with sequencing metrics, resulting in {len(merged_with_qc)} records"
        )
        context.log.info(f"merged_with_qc columns: {merged_with_qc.columns.tolist()}")
        context.log.info(
            f"Sequencing metrics columns: {sequencing_summary_metrics.columns.tolist()}"
        )
        context.log.info(
            f"combined_taxonomic_data columns: {combined_taxonomic_data.columns.tolist()}"
        )

        # Apply enhanced filtering with QC metrics
        species_data = merged_with_qc[
            # Quality control filters
            (merged_with_qc["total_reads"] >= 1_000_000)
            # Updated taxonomic filters
            & (merged_with_qc["category"] == "viruses")
            & (merged_with_qc["is_phage"] == False)
            & (merged_with_qc["tax_level"] == 1)
            # Keep existing metadata filter
        ]

        context.log.info(
            f"Filtered {len(species_data)} records from {len(combined_taxonomic_data)} after applying QC filters"
        )

    return species_data
