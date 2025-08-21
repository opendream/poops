import os
from datetime import datetime
from dagster import ConfigurableResource, EnvVar, InitResourceContext


class OutputDataLocationResource(ConfigurableResource):
    """
    Configurable resource for output directory location, used by custom batch IOManager.
    Reads from the MGS_OUTPUT_DIR environment variable, or defaults to './processed_samples'.
    Creates a unique run subfolder for each workflow execution using the format:
    run_yyyymmdd_uniqueid, where uniqueid is the first 8 characters of the Dagster run_id.
    """

    # Retrieve the environment variable without providing a default
    base_output_dir: str = EnvVar("MGS_OUTPUT_DIR").get_value()
    
    def __init__(self, context: InitResourceContext = None, **kwargs):
        super().__init__(**kwargs)
        
        # Verify that the output directory exists
        if not os.path.exists(self.base_output_dir):
            raise ValueError(f"Output directory specified in MGS_OUTPUT_DIR environment variable does not exist: {self.base_output_dir}")
        
        date_str = datetime.now().strftime("%Y%m%d")
        
        # Use the Dagster run_id if available, otherwise fallback to a unique identifier
        if context and context.instance and context.run_id:
            # Use first 8 chars of the Dagster run_id
            unique_id = context.run_id[:8]
        else:
            unique_id = "default"
            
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
