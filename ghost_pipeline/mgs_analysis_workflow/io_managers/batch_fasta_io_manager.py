import os
from typing import Dict, Union
from dagster import ConfigurableIOManager, OutputContext, InputContext

from mgs_analysis_workflow.resources import OutputDataLocationResource


class BatchFastaIOManager(ConfigurableIOManager):
    """
    IOManager that writes/reads FASTA files to a partitioned output directory.
    Uses OutputDataLocationResource for base output directory.
    """

    output_resource: OutputDataLocationResource

    def _get_partition_dir(self, context: Union[OutputContext, InputContext]) -> str:
        partition_key = context.asset_partition_key
        base_dir = self.output_resource.output_dir
        if partition_key is None:
            raise ValueError("Partition key is required for batch output management.")
            
        # For all partitions, create them in their own subdirectories
        partition_dir = os.path.join(base_dir, partition_key)
        return partition_dir

    def handle_output(self, context: OutputContext, obj: Dict[str, str]) -> None:
        """
        Write filtered FASTA sequences to files.
        
        Args:
            context: Dagster output context
            obj: Dictionary where keys are file names and values are FASTA content strings
        """
        partition_dir = self._get_partition_dir(context)
        os.makedirs(partition_dir, exist_ok=True)
        
        if not isinstance(obj, dict):
            raise TypeError("BatchFastaIOManager only supports dictionary outputs.")
        
        # Write FASTA files 
        for file_key, fasta_content in obj.items():
            filename = f"{file_key}.fasta"
            filepath = os.path.join(partition_dir, filename)
            
            with open(filepath, 'w') as f:
                f.write(fasta_content)
            
            context.log.info(f"Written filtered FASTA file: {filepath}")
    
    def load_input(self, context: InputContext) -> Dict[str, str]:
        """
        Load FASTA files from disk.
        
        Returns:
            Dictionary where keys are file names and values are FASTA content strings
        """
        partition_dir = self._get_partition_dir(context)
        
        fasta_files = {}
        
        if os.path.exists(partition_dir):
            for filename in os.listdir(partition_dir):
                if filename.endswith('.fasta'):
                    file_key = filename.replace('.fasta', '')
                    filepath = os.path.join(partition_dir, filename)
                    
                    with open(filepath, 'r') as f:
                        fasta_files[file_key] = f.read()
        
        return fasta_files