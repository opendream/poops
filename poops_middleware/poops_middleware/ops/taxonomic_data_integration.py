import glob
import os
from pathlib import Path

import pandas as pd
from dagster import AssetMaterialization, Config, MetadataValue, Output, op


# Configuration class for the job
class TaxonomicDataIntegrationConfig(Config):
    """Configuration for taxonomic CSV data integration operation"""

    directory_path: str


# Operation to process all taxonomic CSVs in a directory
@op
def integrate_taxonomic_csvs(context, config: TaxonomicDataIntegrationConfig):
    directory_path = config.directory_path
    context.log.info(f"Processing taxonomic CSVs in directory: {directory_path}")

    # Get all CSV files in the directory
    csv_files = glob.glob(os.path.join(directory_path, "*.csv"))
    context.log.info(f"Found {len(csv_files)} CSV files")

    if not csv_files:
        context.log.warning(f"No CSV files found in {directory_path}")
        return None

    # Read and union all CSV files
    dfs = []
    for file in csv_files:
        context.log.info(f"Reading file: {file}")
        try:
            df = pd.read_csv(file)
            # Add sample_name column from filename (without extension)
            df["sample_name"] = Path(file).stem
            dfs.append(df)

            # Log metadata about this file
            context.log_event(
                AssetMaterialization(
                    asset_key=f"csv_file_{Path(file).stem}",
                    description=f"CSV file: {file}",
                    metadata={
                        "rows": MetadataValue.int(len(df)),
                        "columns": MetadataValue.json(df.columns.tolist()),
                    },
                )
            )
        except Exception as e:
            context.log.error(f"Error reading {file}: {str(e)}")

    if not dfs:
        context.log.warning("No dataframes were successfully loaded")
        return None

    # Union all dataframes
    combined_df = pd.concat(dfs, ignore_index=True)

    context.log_event(
        AssetMaterialization(
            asset_key="combined_taxonomic_data",
            description=f"Combined taxonomic data from {len(dfs)} CSV files",
            metadata={
                "rows": MetadataValue.int(len(combined_df)),
                "columns": MetadataValue.json(combined_df.columns.tolist()),
            },
        )
    )

    return Output(combined_df)
