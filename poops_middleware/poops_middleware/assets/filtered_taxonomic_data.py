import os

import pandas as pd
from dagster import asset


@asset(config_schema={"csv_dir": str})
def filtered_taxonomic_data(context):
    """
    Reads, merges, and filters sample taxon report CSVs from a configurable directory.
    """
    csv_dir = context.op_config["csv_dir"]
    csv_dir = os.path.abspath(csv_dir)

    # List all CSV files
    csv_files = [
        os.path.join(csv_dir, f) for f in os.listdir(csv_dir) if f.endswith(".csv")
    ]
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {csv_dir}")

    def process_csv_file(file_path):
        sample_name = os.path.splitext(os.path.basename(file_path))[0]
        data = pd.read_csv(file_path)
        data["sample_name"] = sample_name
        return data

    all_data = pd.concat([process_csv_file(f) for f in csv_files], ignore_index=True)

    sample_metadata = pd.DataFrame(
        {
            "sample_name": [
                "S2", "S2_M", "S4", "S4_M", "S5", "S5_M", "S5_2", "S5_2_M",
                "S6", "S6_M", "S7", "S7_M", "S8", "S8_M", "S9", "S9_M",
                "S10", "S10_M", "PC1", "PC1_M", "PC2", "PC2_M", "PC3", "PC3_M",
                "PC4", "PC4_M",
            ],
            "base_sample": [
                "s2", "s2", "s4", "s4", "s5", "s5", "s5-2", "s5-2",
                "s6", "s6", "s7", "s7", "s8", "s8", "s9", "s9",
                "s10", "s10", "pc1", "pc1", "pc2", "pc2", "pc3", "pc3",
                "pc4", "pc4",
            ],
            "library_prep": [
                "NGS", "MSSPE", "NGS", "MSSPE", "NGS", "MSSPE", "NGS", "MSSPE",
                "NGS", "MSSPE", "NGS", "MSSPE", "NGS", "MSSPE", "NGS", "MSSPE",
                "NGS", "MSSPE", "NGS", "MSSPE", "NGS", "MSSPE", "NGS", "MSSPE",
                "NGS", "MSSPE",
            ],
        }
    )

    merged_data = pd.merge(all_data, sample_metadata, on="sample_name", how="left")

    species_data = merged_data[
        (merged_data["tax_level"] == 1)
        & (
            (merged_data["nt_rpm"] >= 1)
            | (merged_data["nr_rpm"] >= 1)
            | (merged_data["nt_count"] >= 3)
        )
        & (merged_data["nt_alignment_length"] > 50)
        & (merged_data["is_phage"] == "false")
        & (~merged_data["base_sample"].isna())
    ]

    return species_data