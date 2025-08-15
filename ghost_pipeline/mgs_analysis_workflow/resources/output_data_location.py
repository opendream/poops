import os
import uuid
from datetime import datetime
from dagster import ConfigurableResource, EnvVar


class OutputDataLocationResource(ConfigurableResource):
    """
    Configurable resource for output directory location, used by custom batch IOManager.
    Reads from the MGS_OUTPUT_DIR environment variable, or defaults to './processed_samples'.
    Creates a unique run subfolder for each workflow execution using the format:
    run_yyyymmdd_uniqueid
    """

    base_output_dir: str = EnvVar("MGS_OUTPUT_DIR").get_value(
        default="./processed_samples"
    )
    
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        # Generate a unique run ID when the resource is initialized
        date_str = datetime.now().strftime("%Y%m%d")
        unique_id = str(uuid.uuid4())[:8]  # Use first 8 chars of UUID
        self._run_folder = f"run_{date_str}_{unique_id}"
        self._output_dir = os.path.join(self.base_output_dir, self._run_folder)
        
        # Create the run directory
        os.makedirs(self._output_dir, exist_ok=True)
    
    @property
    def output_dir(self) -> str:
        """
        Returns the complete output directory path including the run subfolder
        """
        return self._output_dir
    
    @property
    def run_id(self) -> str:
        """
        Returns the unique run ID for this execution
        """
        return self._run_folder
