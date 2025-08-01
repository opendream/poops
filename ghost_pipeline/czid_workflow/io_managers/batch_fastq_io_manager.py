import os
import json
from typing import Dict, List, Union, Any
from dagster import ConfigurableIOManager, OutputContext, InputContext

from czid_workflow.resources import FastqOutputLocationResource


class BatchFastqIOManager(ConfigurableIOManager):
    """
    IOManager that writes/reads FASTQ files to a partitioned output directory.
    Uses FastqDataLocationResource for base output directory.
    """

    output_resource: FastqOutputLocationResource

    def _get_partition_dir(self, context: Union[OutputContext, InputContext]) -> str:
        partition_key = getattr(context, 'partition_key', None)
        base_dir = self.output_resource.output_dir
        if partition_key is None:
            raise ValueError("Partition key is required for batch output management.")
        partition_dir = os.path.join(base_dir, partition_key)
        return partition_dir

    def handle_output(self, context: OutputContext, obj: Union[Dict[str, Any], List[str]]) -> None:
        """
        Handle output for FASTQ processing results.
        
        Args:
            context: Dagster output context
            obj: Dictionary of output files (filename -> content) or list of file paths
        """
        partition_dir = self._get_partition_dir(context)
        os.makedirs(partition_dir, exist_ok=True)
        
        if isinstance(obj, dict):
            # Handle dictionary - check if it's a structured output or filename->content mapping
            if len(obj) == 1 and list(obj.keys())[0] in ["outputs", "dir"] or "outputs" in obj:
                # This is a structured miniwdl output - store as JSON
                result_file = os.path.join(partition_dir, "miniwdl_results.json")
                with open(result_file, 'w') as f:
                    json.dump(obj, f, indent=2)
                context.log.info(f"Written miniwdl results to: {result_file}")
            else:
                # Handle dictionary of filename -> content (for processed results)
                for file_key, file_content in obj.items():
                    filepath = os.path.join(partition_dir, file_key)
                    
                    # Handle different content types
                    if isinstance(file_content, str):
                        with open(filepath, 'w') as f:
                            f.write(file_content)
                    else:
                        # Convert non-string content to JSON
                        with open(filepath, 'w') as f:
                            json.dump(file_content, f, indent=2)
                    
                    context.log.info(f"Written output file: {filepath}")
        
        elif isinstance(obj, list):
            # Handle list of file paths - just store the paths in a metadata file
            metadata_file = os.path.join(partition_dir, "input_files.txt")
            with open(metadata_file, 'w') as f:
                for file_path in obj:
                    f.write(f"{file_path}\n")
            
            context.log.info(f"Stored {len(obj)} file paths in: {metadata_file}")
        
        else:
            raise TypeError("BatchFastqIOManager only supports dictionary or list outputs.")
    
    def load_input(self, context: InputContext) -> Union[List[str], Dict[str, Any]]:
        """
        Load data from disk - either file paths or processed results.
        
        Returns:
            List of file paths (for fastq_input_files) or Dictionary of file contents (for processed results)
        """
        partition_dir = self._get_partition_dir(context)
        
        # Determine what type of data to load based on the asset step name
        step_name = context.step_key
        upstream_output_name = context.upstream_output.name if context.upstream_output else ""
        
        # If this is for processed_fastq_results asset, prioritize miniwdl results
        if step_name == "processed_fastq_results" or upstream_output_name == "czid_workflow_results":
            # Check if this is loading miniwdl results
            miniwdl_results_file = os.path.join(partition_dir, "miniwdl_results.json")
            if os.path.exists(miniwdl_results_file):
                # Load miniwdl results
                with open(miniwdl_results_file, 'r') as f:
                    return json.load(f)
        
        # For other assets (like czid_workflow_execution), check for input files first
        # Check if this is loading file paths (input_files.txt exists)
        metadata_file = os.path.join(partition_dir, "input_files.txt")
        if os.path.exists(metadata_file):
            # Load file paths
            file_paths = []
            with open(metadata_file, 'r') as f:
                for line in f:
                    file_path = line.strip()
                    if file_path:
                        file_paths.append(file_path)
            return file_paths
        
        # Check if this is loading miniwdl results (fallback)
        miniwdl_results_file = os.path.join(partition_dir, "miniwdl_results.json")
        if os.path.exists(miniwdl_results_file):
            # Load miniwdl results
            with open(miniwdl_results_file, 'r') as f:
                return json.load(f)
        
        # Otherwise, load processed results as dictionary
        processed_results = {}
        if os.path.exists(partition_dir):
            for filename in os.listdir(partition_dir):
                if filename in ["input_files.txt", "miniwdl_results.json"]:
                    continue  # Skip metadata files
                    
                filepath = os.path.join(partition_dir, filename)
                if os.path.isfile(filepath):
                    try:
                        # Try to load as JSON first
                        with open(filepath, 'r', encoding='utf-8') as f:
                            content = f.read()
                            try:
                                processed_results[filename] = json.loads(content)
                            except json.JSONDecodeError:
                                processed_results[filename] = content
                    except UnicodeDecodeError:
                        # Skip binary files
                        context.log.warning(f"Skipping binary file: {filename}")
                        continue
        
        return processed_results