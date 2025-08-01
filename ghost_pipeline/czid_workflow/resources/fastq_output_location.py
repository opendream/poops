import os
from dagster import ConfigurableResource
from pydantic import Field


class FastqOutputLocationResource(ConfigurableResource):
    """
    Resource for managing FASTQ output data directory locations.
    Independent from poops_middleware resources.
    """
    
    output_dir: str = Field(
        description="Directory for FASTQ processing output files",
        default=os.getenv("FASTQ_OUTPUT_DIR", "/data/fastq_output")
    )
    
    def get_output_dir(self) -> str:
        """Get the output directory path"""
        return self.output_dir
    
    def ensure_output_dir(self) -> None:
        """Ensure the output directory exists"""
        os.makedirs(self.output_dir, exist_ok=True)
    
    def get_run_output_dir(self, run_id: str) -> str:
        """Get the output directory for a specific run"""
        run_output_dir = os.path.join(self.output_dir, run_id)
        os.makedirs(run_output_dir, exist_ok=True)
        return run_output_dir