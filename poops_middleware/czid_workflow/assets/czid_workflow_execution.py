import os
from dagster import asset, AssetExecutionContext
from typing import Dict, List, Any

from czid_workflow.partitions import fastq_run_partitions
from czid_workflow.resources import CzidWorkflowsResource, FastqOutputLocationResource


@asset(
    partitions_def=fastq_run_partitions,
    required_resource_keys={"czid_workflows", "fastq_output_location"},
    io_manager_key="miniwdl_results_io_manager"
)
def czid_workflow_results(context: AssetExecutionContext, fastq_input_files: List[str]) -> Dict[str, Any]:
    """
    Asset that executes czid-workflows tool and returns results.
    Processes FASTQ files through the external czid-workflows tool.
    """
    czid_workflows = context.resources.czid_workflows
    fastq_output_location = context.resources.fastq_output_location
    run_id = context.partition_key
    
    # Get input files from upstream asset (this should be the list of file paths)
    input_file_paths = fastq_input_files
    
    if not input_file_paths:
        raise ValueError(f"No input files available for run: {run_id}")
    
    context.log.info(f"Processing {len(input_file_paths)} input files: {input_file_paths}")
    
    # Get output directory for this run
    output_dir = fastq_output_location.get_run_output_dir(run_id)
    
    # Debug environment before execution
    debug_info = czid_workflows.debug_environment()
    context.log.info(f"🔍 Environment diagnostics: {debug_info}")
    
    # Execute czid-workflows
    context.log.info(f"Executing czid-workflows for run {run_id}")
    context.log.info(f"Input files: {input_file_paths}")
    context.log.info(f"Output directory: {output_dir}")
    context.log.info(f"Cache directory will be: {debug_info.get('cache_dir', 'unknown')}")
    
    result = czid_workflows.execute_workflow(
        input_files=input_file_paths,
        output_dir=output_dir,
        workflow_type="short-read-mngs",
        logger=context.log
    )
    
    # Log detailed execution results
    context.log.info(f"Command executed: {result['command']}")
    
    # Check execution result
    if result["status"] == "error":
        context.log.error(f"❌ czid-workflows execution failed")
        context.log.error(f"Command: {result['command']}")
        context.log.error(f"Return code: {result.get('return_code', 'unknown')}")
        context.log.error(f"Error: {result['error']}")
        
        if result.get('stdout'):
            context.log.error(f"STDOUT:\n{result['stdout']}")
        if result.get('stderr'):
            context.log.error(f"STDERR:\n{result['stderr']}")
        
        raise RuntimeError(f"czid-workflows execution failed: {result['error']}")
    
    context.log.info(f"czid-workflows execution completed successfully")
    
    # Return the miniwdl output directly
    miniwdl_outputs = result.get("miniwdl_outputs")
    workflow_dir = result.get("workflow_dir")
    
    if miniwdl_outputs:
        context.log.info(f"📁 Workflow directory: {workflow_dir}")
        context.log.info(f"🔧 Found {len(miniwdl_outputs.get('outputs', {}))} workflow outputs")
        
        # Return the miniwdl output as-is
        return miniwdl_outputs
    
    else:
        # Fallback - return empty structure if no miniwdl output
        context.log.warning("⚠️ No structured miniwdl output found")
        return {
            "dir": workflow_dir or "unknown",
            "outputs": {}
        }