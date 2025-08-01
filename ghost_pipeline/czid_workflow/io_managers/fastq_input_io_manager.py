import os
from typing import List
from dagster import ConfigurableIOManager, OutputContext, InputContext

from czid_workflow.resources import FastqOutputLocationResource


class FastqInputIOManager(ConfigurableIOManager):
    """
    IO Manager specifically for handling FASTQ input file paths.
    Stores and loads lists of file paths for the fastq_input_files asset.
    """

    output_resource: FastqOutputLocationResource

    def _get_partition_dir(self, context) -> str:
        partition_key = getattr(context, 'partition_key', None)
        base_dir = self.output_resource.output_dir
        if partition_key is None:
            raise ValueError("Partition key is required for batch output management.")
        partition_dir = os.path.join(base_dir, partition_key)
        return partition_dir

    def handle_output(self, context: OutputContext, obj: List[str]) -> None:
        """
        Store list of FASTQ file paths.
        
        Args:
            context: Dagster output context
            obj: List of FASTQ file paths
        """
        partition_dir = self._get_partition_dir(context)
        os.makedirs(partition_dir, exist_ok=True)
        
        # Store file paths in input_files.txt
        metadata_file = os.path.join(partition_dir, "input_files.txt")
        with open(metadata_file, 'w') as f:
            for file_path in obj:
                f.write(f"{file_path}\n")
        
        context.log.info(f"Stored {len(obj)} file paths in: {metadata_file}")
    
    def load_input(self, context: InputContext) -> List[str]:
        """
        Load list of FASTQ file paths.
        
        Returns:
            List of file paths
        """
        partition_dir = self._get_partition_dir(context)
        metadata_file = os.path.join(partition_dir, "input_files.txt")
        
        if not os.path.exists(metadata_file):
            raise FileNotFoundError(f"Input files metadata not found: {metadata_file}")
        
        file_paths = []
        with open(metadata_file, 'r') as f:
            for line in f:
                file_path = line.strip()
                if file_path:
                    file_paths.append(file_path)
        
        return file_paths