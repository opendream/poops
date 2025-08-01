import os
from dagster import ConfigurableResource
from pydantic import Field


class FastqDataLocationResource(ConfigurableResource):
    """
    Resource for managing FASTQ input data directory locations.
    Independent from poops_middleware resources.
    """
    
    input_dir: str = Field(
        description="Directory containing FASTQ input files",
        default=os.getenv("FASTQ_INPUT_DIR", "/data/fastq_input")
    )
    
    def get_input_dir(self) -> str:
        """Get the input directory path"""
        return self.input_dir
    
    def list_run_directories(self) -> list:
        """List all run directories in the input directory"""
        if not os.path.exists(self.input_dir):
            return []
        
        run_dirs = []
        
        try:
            for item in os.listdir(self.input_dir):
                # Skip hidden directories and temp directories
                if item.startswith('.') or item.startswith('~') or item.endswith('.tmp'):
                    continue
                    
                item_path = os.path.join(self.input_dir, item)
                
                # Only include directories that are readable
                if os.path.isdir(item_path) and os.access(item_path, os.R_OK):
                    run_dirs.append(item)
        except PermissionError:
            # Return empty list if we can't read the input directory
            return []
        
        return sorted(run_dirs)
    
    def get_fastq_files(self, run_directory: str) -> list:
        """Get all FASTQ files in a specific run directory"""
        run_path = os.path.join(self.input_dir, run_directory)
        if not os.path.exists(run_path):
            return []
        
        fastq_files = []
        fastq_extensions = ('.fastq', '.fq', '.fastq.gz', '.fq.gz')
        
        try:
            for file in os.listdir(run_path):
                # Skip hidden files and temp files
                if file.startswith('.') or file.startswith('~') or file.endswith('.tmp'):
                    continue
                    
                # Check for FASTQ file extensions
                if file.lower().endswith(fastq_extensions):
                    file_path = os.path.join(run_path, file)
                    
                    # Verify file is readable and has content
                    if os.path.isfile(file_path) and os.access(file_path, os.R_OK):
                        try:
                            # Check if file has content (not empty)
                            if os.path.getsize(file_path) > 0:
                                fastq_files.append(file_path)
                        except OSError:
                            # Skip files that can't be accessed
                            continue
        except PermissionError:
            # Return empty list if we can't read the directory
            return []
        
        return sorted(fastq_files)