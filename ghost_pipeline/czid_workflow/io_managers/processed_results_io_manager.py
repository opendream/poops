import os
import json
from typing import Dict
from dagster import ConfigurableIOManager, OutputContext, InputContext

from czid_workflow.resources import FastqOutputLocationResource


class ProcessedResultsIOManager(ConfigurableIOManager):
    """
    IO Manager specifically for handling processed CZID workflow results.
    Stores and loads the final processed outputs (CSV files, FASTA files, etc.).
    """

    output_resource: FastqOutputLocationResource

    def _get_partition_dir(self, context) -> str:
        partition_key = getattr(context, 'partition_key', None)
        base_dir = self.output_resource.output_dir
        if partition_key is None:
            raise ValueError("Partition key is required for batch output management.")
        partition_dir = os.path.join(base_dir, partition_key)
        return partition_dir

    def handle_output(self, context: OutputContext, obj: Dict[str, str]) -> None:
        """
        Store processed results as individual files in a dedicated subdirectory.
        
        Args:
            context: Dagster output context
            obj: Dictionary mapping filename to file content
        """
        partition_dir = self._get_partition_dir(context)
        
        # Create a subdirectory for processed results
        processed_dir = os.path.join(partition_dir, "processed_results")
        os.makedirs(processed_dir, exist_ok=True)
        
        # Store each file individually in the processed_results subdirectory
        for filename, content in obj.items():
            filepath = os.path.join(processed_dir, filename)
            
            # Ensure parent directory exists
            os.makedirs(os.path.dirname(filepath), exist_ok=True)
            
            # Write content to file
            with open(filepath, 'w', encoding='utf-8') as f:
                f.write(content)
            
            context.log.info(f"Stored processed file: {filepath}")
        
        context.log.info(f"Stored {len(obj)} processed result files in: {processed_dir}")
    
    def load_input(self, context: InputContext) -> Dict[str, str]:
        """
        Load processed results from individual files in the processed_results subdirectory.
        
        Returns:
            Dictionary mapping filename to file content
        """
        partition_dir = self._get_partition_dir(context)
        processed_dir = os.path.join(partition_dir, "processed_results")
        
        if not os.path.exists(processed_dir):
            raise FileNotFoundError(f"Processed results directory not found: {processed_dir}")
        
        processed_results = {}
        
        # Load all files in the processed_results subdirectory
        for filename in os.listdir(processed_dir):
            filepath = os.path.join(processed_dir, filename)
            if os.path.isfile(filepath):
                try:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        content = f.read()
                        processed_results[filename] = content
                except UnicodeDecodeError:
                    # Skip binary files
                    context.log.warning(f"Skipping binary file: {filename}")
                    continue
        
        return processed_results