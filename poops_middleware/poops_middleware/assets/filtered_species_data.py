import pandas as pd
from dagster import asset

from ..partitions import batch_partitions
from .merged_taxonomic_data import merged_taxonomic_data


@asset(partitions_def=batch_partitions, io_manager_key="batch_csv_io_manager")
def filtered_species_data(context, merged_taxonomic_data):
    """
    Filter merged taxonomic data for species-level results with quality and metadata criteria.
    """
    species_data = merged_taxonomic_data[
        (merged_taxonomic_data["tax_level"] == 1)
        & (
            (merged_taxonomic_data["nt_rpm"] >= 1)
            | (merged_taxonomic_data["nr_rpm"] >= 1)
            | (merged_taxonomic_data["nt_count"] >= 3)
        )
        & (merged_taxonomic_data["nt_alignment_length"] > 50)
        & (merged_taxonomic_data["is_phage"] == "false")
        & (~merged_taxonomic_data["base_sample"].isna())
    ]
    return species_data
