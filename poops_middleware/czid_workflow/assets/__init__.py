from .fastq_input_asset import fastq_input_files
from .czid_workflow_execution import czid_workflow_results
from .processed_results import processed_fastq_results

# Group all assets for easy import
all_assets = [
    fastq_input_files,
    czid_workflow_results,
    processed_fastq_results
]

__all__ = [
    "fastq_input_files",
    "czid_workflow_results", 
    "processed_fastq_results",
    "all_assets"
]