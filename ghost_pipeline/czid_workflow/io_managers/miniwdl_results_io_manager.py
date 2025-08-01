import os
import json
from typing import Dict, Any
from dagster import ConfigurableIOManager, OutputContext, InputContext

from czid_workflow.resources import FastqOutputLocationResource


class MiniwdlResultsIOManager(ConfigurableIOManager):
    """
    IO Manager specifically for handling miniwdl workflow results.
    Stores and loads structured miniwdl output dictionaries.
    """

    output_resource: FastqOutputLocationResource

    def _get_partition_dir(self, context) -> str:
        partition_key = getattr(context, 'partition_key', None)
        base_dir = self.output_resource.output_dir
        if partition_key is None:
            raise ValueError("Partition key is required for batch output management.")
        partition_dir = os.path.join(base_dir, partition_key)
        return partition_dir

    def handle_output(self, context: OutputContext, obj: Dict[str, Any]) -> None:
        """
        Store miniwdl workflow results as JSON.
        
        Args:
            context: Dagster output context
            obj: Dictionary containing miniwdl outputs and metadata
        """
        partition_dir = self._get_partition_dir(context)
        os.makedirs(partition_dir, exist_ok=True)
        
        # Store miniwdl results as JSON
        result_file = os.path.join(partition_dir, "miniwdl_results.json")
        with open(result_file, 'w') as f:
            json.dump(obj, f, indent=2)
        
        context.log.info(f"Stored miniwdl results to: {result_file}")
        
        # Log summary of outputs
        if "outputs" in obj:
            outputs_count = len(obj["outputs"])
            context.log.info(f"Stored {outputs_count} workflow outputs")
    
    def load_input(self, context: InputContext) -> Dict[str, Any]:
        """
        Load miniwdl workflow results from JSON.
        
        Returns:
            Dictionary containing miniwdl outputs and metadata
        """
        partition_dir = self._get_partition_dir(context)
        result_file = os.path.join(partition_dir, "miniwdl_results.json")
        
        if not os.path.exists(result_file):
            raise FileNotFoundError(f"Miniwdl results not found: {result_file}")
        
        with open(result_file, 'r') as f:
            return json.load(f)