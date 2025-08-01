import glob
import os
from pathlib import Path

import pandas as pd
from dagster import AssetExecutionContext, AssetMaterialization, MetadataValue, asset

from ..partitions import batch_partitions


@asset(
    partitions_def=batch_partitions,
    config_schema={"directory_path": str},
    io_manager_key="batch_csv_io_manager",
)
def combined_taxonomic_data(context: AssetExecutionContext):
    directory_path = context.op_config["directory_path"]
    batch_id = context.partition_key
    context.log.info(f"Processing batch {batch_id} in directory: {directory_path}")

    csv_files = glob.glob(os.path.join(directory_path, "*.csv"))
    # should skip this name `sequencing_summary_metrics`
    csv_files = [f for f in csv_files if "sequencing_summary_metrics.csv" not in f]

    context.log.info(f"Found {len(csv_files)} CSV files")

    if not csv_files:
        context.log.warning(f"No CSV files found in {directory_path}")
        return None

    dfs = []
    for file in csv_files:
        context.log.info(f"Reading file: {file}")
        try:
            df = pd.read_csv(file, dtype_backend='numpy_nullable')
            df["sample_name"] = Path(file).stem
            dfs.append(df)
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

    return combined_df
