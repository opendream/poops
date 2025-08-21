import os
from typing import Union

import pandas as pd
from dagster import ConfigurableIOManager, InputContext, OutputContext

from mgs_analysis_workflow.resources import OutputDataLocationResource


class BatchCSVIOManager(ConfigurableIOManager):
    """
    IOManager that writes/reads DataFrames as CSVs to a partitioned output directory.
    Uses OutputDataLocationResource for base output directory.
    """

    output_resource: OutputDataLocationResource

    def _get_path(self, context: Union[OutputContext, InputContext]) -> str:
        # We still need partition_key for validation, but won't use it in the path
        partition_key = context.asset_partition_key
        asset_name = context.asset_key.path[-1]
        base_dir = self.output_resource.output_dir
        
        if partition_key is None:
            raise ValueError("Partition key is required for batch output management.")
            
        # Store files directly in the output directory without partition subfolder
        return os.path.join(base_dir, f"{asset_name}.csv")

    def handle_output(self, context: OutputContext, obj):
        file_path = self._get_path(context)
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        if not isinstance(obj, pd.DataFrame):
            raise TypeError("BatchCSVIOManager only supports pandas DataFrame outputs.")
        obj.to_csv(file_path, index=False)

    def load_input(self, context: InputContext):
        file_path = self._get_path(context)
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Expected input file not found: {file_path}")
        return pd.read_csv(file_path)
