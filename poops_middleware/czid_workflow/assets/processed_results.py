import json
from dagster import asset, AssetExecutionContext
from typing import Dict, Any

from czid_workflow.partitions import fastq_run_partitions


@asset(
    partitions_def=fastq_run_partitions,
    io_manager_key="batch_fastq_io_manager"
)
def processed_fastq_results(context: AssetExecutionContext, czid_workflow_results: Dict[str, Any]) -> Dict[str, str]:
    """
    Asset that processes and formats the results from czid-workflows.
    Performs any necessary post-processing of the workflow output.
    """
    run_id = context.partition_key
    
    # Get results from upstream asset
    workflow_results = czid_workflow_results
    
    if not workflow_results:
        context.log.warning(f"No workflow results available for run: {run_id}")
        return {}
    
    processed_results = {}
    
    # Handle the miniwdl output structure
    if "outputs" in workflow_results:
        # This is the structured miniwdl output
        outputs = workflow_results["outputs"]
        workflow_dir = workflow_results.get("dir", "unknown")
        
        context.log.info(f"Processing miniwdl outputs from workflow directory: {workflow_dir}")
        context.log.info(f"Found {len(outputs)} workflow outputs")
        
        # Process each output in the miniwdl results
        for output_key, output_value in outputs.items():
            context.log.info(f"Processing output: {output_key}")
            
            if output_value is None:
                processed_results[f"{output_key}_status"] = "null"
                context.log.info(f"Output {output_key} is null (not generated)")
            elif isinstance(output_value, list):
                # Handle array outputs
                processed_results[f"{output_key}_count"] = str(len(output_value))
                processed_results[f"{output_key}_files"] = json.dumps(output_value, indent=2)
                context.log.info(f"Output {output_key} contains {len(output_value)} files")
            elif isinstance(output_value, str):
                # Handle file path outputs
                processed_results[output_key] = output_value
                context.log.info(f"Output {output_key} is a file: {output_value}")
            else:
                # Handle other types
                processed_results[f"{output_key}_data"] = json.dumps(output_value, indent=2)
                context.log.info(f"Output {output_key} is structured data")
        
        # Add workflow metadata
        processed_results["workflow_directory"] = workflow_dir
        processed_results["total_outputs"] = str(len(outputs))
        
    else:
        # Fallback for unexpected structure
        context.log.warning("Unexpected workflow results structure - storing as JSON")
        processed_results["raw_results"] = json.dumps(workflow_results, indent=2)
    
    context.log.info(f"Processed {len(processed_results)} output files for run {run_id}")
    return processed_results