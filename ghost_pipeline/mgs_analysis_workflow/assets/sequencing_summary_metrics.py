import os

import pandas as pd
from dagster import asset

from ..partitions import batch_partitions


@asset(
    partitions_def=batch_partitions,
    config_schema={"directory_path": str},
    io_manager_key="batch_csv_io_manager",
)
def sequencing_summary_metrics(context):
    """
    Load sequencing summary metrics from CZID for quality control filtering.
    """
    directory_path = context.op_config["directory_path"]
    metrics_path = os.path.join(directory_path, "sequencing_summary_metrics.csv")

    if not os.path.exists(metrics_path):
        context.log.warning(f"Sequencing metrics file not found at {metrics_path}")
        return pd.DataFrame()

    context.log.info(f"Loading sequencing metrics from {metrics_path}")
    metrics_df = pd.read_csv(metrics_path, dtype_backend='numpy_nullable')

    # Clean sample names to match taxonomic data format
    # Remove suffixes like _S28, _S25, etc. from sample_name column
    metrics_df["sample_name_clean"] = metrics_df["sample_name"].str.replace(
        r"_S\d+$", "", regex=True
    )

    context.log.info(f"Loaded {len(metrics_df)} sequencing metrics records")

    return metrics_df
