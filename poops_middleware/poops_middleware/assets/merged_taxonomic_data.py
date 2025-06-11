import pandas as pd
from dagster import asset

from ..partitions import batch_partitions
from .combined_taxonomic_data import combined_taxonomic_data


@asset(
    partitions_def=batch_partitions,
    io_manager_key="batch_csv_io_manager",
    description="Merges the combined taxonomic data with predefined sample metadata, adding 'base_sample' and 'library_prep' columns.",
)
def merged_taxonomic_data(context, combined_taxonomic_data):
    """
    Merge combined taxonomic data with sample metadata.
    """
    sample_metadata = pd.DataFrame(
        {
            "sample_name": [
                "S2",
                "S2_M",
                "S4",
                "S4_M",
                "S5",
                "S5_M",
                "S5_2",
                "S5_2_M",
                "S6",
                "S6_M",
                "S7",
                "S7_M",
                "S8",
                "S8_M",
                "S9",
                "S9_M",
                "S10",
                "S10_M",
                "PC1",
                "PC1_M",
                "PC2",
                "PC2_M",
                "PC3",
                "PC3_M",
                "PC4",
                "PC4_M",
            ],
            "base_sample": [
                "s2",
                "s2",
                "s4",
                "s4",
                "s5",
                "s5",
                "s5-2",
                "s5-2",
                "s6",
                "s6",
                "s7",
                "s7",
                "s8",
                "s8",
                "s9",
                "s9",
                "s10",
                "s10",
                "pc1",
                "pc1",
                "pc2",
                "pc2",
                "pc3",
                "pc3",
                "pc4",
                "pc4",
            ],
            "library_prep": [
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
                "NGS",
                "MSSPE",
            ],
        }
    )

    merged_data = pd.merge(
        combined_taxonomic_data, sample_metadata, on="sample_name", how="left"
    )
    return merged_data
