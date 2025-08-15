import subprocess
import os
import threading
import time
import json
from dagster import ConfigurableResource
from pydantic import Field
from typing import Dict, List, Any


class CzidWorkflowsResource(ConfigurableResource):
    """
    Resource for executing czid-workflows tool via miniwdl.
    Independent resource for CZID workflow processing.
    """
    
    czid_workflows_path: str = Field(
        description="Path to the czid-workflows directory",
        default=os.getenv("CZID_WORKFLOWS_PATH", "/usr/local/czid-workflows")
    )
    
    working_dir: str = Field(
        description="Working directory for czid-workflows execution",
        default="/tmp/czid_processing"
    )
    
    miniwdl_storage_dir: str = Field(
        description="Storage directory for miniwdl cache and working files",
        default=os.getenv("MINIWDL_STORAGE_DIR", "./storage/miniwdl")
    )

    miniwdl_input_file: str = Field(
        description="Path to the miniwdl input file, relative to czid_workflows_path",
        default=os.getenv("MINIWDL_INPUT_FILE", "workflows/short-read-mngs/test/local_test_viral.yml")
    )
    
    timeout_seconds: int = Field(
        description="Timeout in seconds for miniwdl execution",
        default=int(os.getenv("MINIWDL_TIMEOUT", "3600"))  # 1 hour default
    )
    
    def _stream_output(self, pipe, stream_name: str, logger, output_buffer: list):
        """Stream output from subprocess pipe to logger and buffer"""
        try:
            for line in iter(pipe.readline, ''):
                if line:
                    line = line.rstrip()
                    output_buffer.append(line)
                    logger.info(f"[{stream_name}] {line}")
        except Exception as e:
            logger.warning(f"Error streaming {stream_name}: {e}")
        finally:
            pipe.close()
    
    def execute_workflow(self, input_files: List[str], output_dir: str, workflow_type: str = "short-read-mngs", logger=None) -> Dict[str, Any]:
        """
        Execute czid-workflows tool with the given parameters using miniwdl.
        
        Args:
            input_files: List of FASTQ file paths (expects paired-end: R1 and R2)
            output_dir: Output directory for results
            workflow_type: Type of workflow to run (default: short-read-mngs)
            
        Returns:
            Dictionary containing execution results and output file paths
        """
        # Ensure output directory exists
        os.makedirs(output_dir, exist_ok=True)
        os.makedirs(self.working_dir, exist_ok=True)
        
        # Extract sample name from input files
        sample_name = None
        if len(input_files) > 0:
            # Try to extract sample name from the first file
            filename = os.path.basename(input_files[0])
            # Remove _R1, _1, .R1, etc. from filename
            for pattern in ['_R1', '_r1', '.R1', '.r1', '_1']:
                if pattern in filename:
                    sample_name = filename.split(pattern)[0]
                    break
            
            # If we couldn't extract, use the base filename
            if not sample_name:
                sample_name = os.path.splitext(filename)[0]
                
            if logger:
                logger.info(f"Extracted sample name: {sample_name}")
        
        # Validate input files (expect paired-end FASTQ files)
        if len(input_files) != 2:
            return {
                "status": "error",
                "stdout": "",
                "stderr": f"Expected exactly 2 FASTQ files (R1 and R2), got {len(input_files)}: {input_files}",
                "output_files": [],
                "command": "",
                "error": "Invalid input file count",
                "sample_name": sample_name
            }
        
        # Sort files to ensure R1 comes before R2
        input_files.sort()
        fastq_r1 = input_files[0]
        fastq_r2 = input_files[1]
        
        # Validate input files exist
        for file_path in [fastq_r1, fastq_r2]:
            if not os.path.exists(file_path):
                return {
                    "status": "error",
                    "stdout": "",
                    "stderr": f"Input file does not exist: {file_path}",
                    "output_files": [],
                    "command": "",
                    "error": f"File not found: {file_path}"
                }
        
        # Build miniwdl command
        miniwdl_path = os.path.join(self.czid_workflows_path, ".venv", "bin", "miniwdl")
        wdl_file = os.path.join(self.czid_workflows_path, "workflows", workflow_type, "local_driver.wdl")
        input_file = os.path.join(self.czid_workflows_path, self.miniwdl_input_file)
        
        # Validate required files exist
        for required_file, name in [(miniwdl_path, "miniwdl"), (wdl_file, "WDL file"), (input_file, "input file")]:
            if not os.path.exists(required_file):
                return {
                    "status": "error",
                    "stdout": "",
                    "stderr": f"Required {name} not found: {required_file}",
                    "output_files": [],
                    "command": "",
                    "error": f"Missing {name}"
                }
        
        cmd = [
            miniwdl_path,
            "run",
            wdl_file,
            f"docker_image_id=czid-{workflow_type}",
            f"fastqs_0={fastq_r1}",
            f"fastqs_1={fastq_r2}",
            "-i", input_file,
            "-d", output_dir
        ]
        
        try:
            # Set up environment variables for miniwdl
            env = os.environ.copy()
            
            # Determine storage directory (absolute or relative to czid_workflows_path)
            if os.path.isabs(self.miniwdl_storage_dir):
                storage_base = self.miniwdl_storage_dir
            else:
                storage_base = os.path.join(self.czid_workflows_path, self.miniwdl_storage_dir)
            
            # Set up miniwdl directories
            cache_dir = os.path.join(storage_base, "download_cache")
            work_dir = os.path.join(storage_base, "work")
            
            # Create directories
            os.makedirs(cache_dir, exist_ok=True)
            os.makedirs(work_dir, exist_ok=True)
            
            # Set miniwdl environment variables
            env["MINIWDL__DOWNLOAD_CACHE__DIR"] = cache_dir
            env["MINIWDL__WORKFLOW__LOCAL_RUN_DIR"] = work_dir
            env["MINIWDL__DOWNLOAD_CACHE__GET"] = "true"
            env["MINIWDL__DOWNLOAD_CACHE__PUT"] = "true"
            
            if logger:
                logger.info(f"🚀 Starting miniwdl execution: {' '.join(cmd)}")
                logger.info(f"⏱️  Timeout set to {self.timeout_seconds} seconds")
                
                # Execute with streaming output
                process = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    stdin=subprocess.PIPE,  # Provide stdin to avoid hanging
                    text=True,
                    cwd=self.czid_workflows_path,
                    env=env,
                    bufsize=0,  # Unbuffered
                    universal_newlines=True
                )
                
                # Set up output buffers
                stdout_buffer = []
                stderr_buffer = []
                
                # Start streaming threads
                stdout_thread = threading.Thread(
                    target=self._stream_output,
                    args=(process.stdout, "STDOUT", logger, stdout_buffer),
                    daemon=True
                )
                stderr_thread = threading.Thread(
                    target=self._stream_output,
                    args=(process.stderr, "STDERR", logger, stderr_buffer),
                    daemon=True
                )
                
                stdout_thread.start()
                stderr_thread.start()
                
                # Wait for process to complete with timeout
                try:
                    start_time = time.time()
                    last_output_time = start_time
                    
                    while process.poll() is None:
                        current_time = time.time()
                        
                        # Check if we have new output (reset timeout if we do)
                        if len(stdout_buffer) > 0 or len(stderr_buffer) > 0:
                            last_output_time = current_time
                        
                        # Check for timeout
                        if current_time - last_output_time > self.timeout_seconds:
                            logger.error(f"⏰ Process timeout after {self.timeout_seconds} seconds of no output")
                            process.terminate()
                            time.sleep(5)  # Give it a chance to terminate gracefully
                            if process.poll() is None:
                                logger.error("🔥 Force killing process")
                                process.kill()
                            raise subprocess.TimeoutExpired(cmd, self.timeout_seconds)
                        
                        # Sleep briefly to avoid busy waiting
                        time.sleep(1)
                    
                    return_code = process.returncode
                    
                    # Wait for streaming threads to finish
                    stdout_thread.join(timeout=10)
                    stderr_thread.join(timeout=10)
                    
                    # Check return code
                    if return_code != 0:
                        raise subprocess.CalledProcessError(
                            return_code, cmd, 
                            output='\n'.join(stdout_buffer),
                            stderr='\n'.join(stderr_buffer)
                        )
                    
                    stdout_text = '\n'.join(stdout_buffer)
                    stderr_text = '\n'.join(stderr_buffer)
                    
                except subprocess.TimeoutExpired:
                    # Force kill if still running
                    if process.poll() is None:
                        process.kill()
                    raise
                
            else:
                # Fallback to non-streaming execution
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    check=True,
                    cwd=self.czid_workflows_path,
                    env=env
                )
                stdout_text = result.stdout
                stderr_text = result.stderr
            
            # Parse miniwdl JSON output
            miniwdl_outputs = None
            workflow_dir = None
            
            try:
                # miniwdl outputs JSON at the end of stdout, but it may span multiple lines
                if stdout_text.strip():
                    # Find the start of the JSON block (look for opening brace)
                    lines = stdout_text.strip().split('\n')
                    json_start_idx = -1
                    
                    # Look for the JSON block starting from the end
                    for i in range(len(lines) - 1, -1, -1):
                        line = lines[i].strip()
                        if line.startswith('{'):
                            json_start_idx = i
                            break
                    
                    if json_start_idx >= 0:
                        # Extract all lines from the JSON start to the end
                        json_lines = lines[json_start_idx:]
                        json_text = '\n'.join(json_lines)
                        
                        # Try to parse the complete JSON
                        miniwdl_outputs = json.loads(json_text)
                        workflow_dir = miniwdl_outputs.get('dir')
                
                if logger:
                    if miniwdl_outputs:
                        logger.info(f"✅ miniwdl execution completed successfully")
                        logger.info(f"📁 Workflow directory: {workflow_dir}")
                        logger.info(f"🔧 Found {len(miniwdl_outputs.get('outputs', {}))} workflow outputs")
                    else:
                        logger.warning("⚠️ Could not parse miniwdl JSON output")
                
            except json.JSONDecodeError as e:
                if logger:
                    logger.warning(f"⚠️ Failed to parse miniwdl JSON output: {e}")
                miniwdl_outputs = None
            
            # Collect all output files (fallback method)
            all_output_files = []
            if os.path.exists(output_dir):
                for root, dirs, files in os.walk(output_dir):
                    for file in files:
                        all_output_files.append(os.path.join(root, file))
            
            return {
                "status": "success",
                "stdout": stdout_text,
                "stderr": stderr_text,
                "output_files": all_output_files,
                "miniwdl_outputs": miniwdl_outputs,
                "workflow_dir": workflow_dir,
                "command": " ".join(cmd),
                "sample_name": sample_name
            }
            
        except subprocess.TimeoutExpired as e:
            if logger:
                logger.error(f"⏰ miniwdl execution timed out after {self.timeout_seconds} seconds")
            
            return {
                "status": "error",
                "stdout": "",
                "stderr": f"Process timed out after {self.timeout_seconds} seconds",
                "output_files": [],
                "command": " ".join(cmd),
                "error": f"Timeout after {self.timeout_seconds} seconds",
                "return_code": -1,
                "sample_name": sample_name
            }
        
        except subprocess.CalledProcessError as e:
            if logger:
                logger.error(f"❌ miniwdl execution failed with return code {e.returncode}")
            
            # Get more detailed error information
            error_details = {
                "status": "error",
                "stdout": e.output or e.stdout or "",
                "stderr": e.stderr or "",
                "output_files": [],
                "command": " ".join(cmd),
                "error": str(e),
                "return_code": e.returncode,
                "sample_name": sample_name
            }
            
            return error_details
    
    def validate_installation(self) -> bool:
        """Check if czid-workflows is installed and accessible"""
        try:
            miniwdl_path = os.path.join(self.czid_workflows_path, ".venv", "bin", "miniwdl")
            result = subprocess.run(
                [miniwdl_path, "--help"],
                capture_output=True,
                text=True,
                check=True
            )
            return True
        except (subprocess.CalledProcessError, FileNotFoundError):
            return False
    
    def debug_environment(self) -> Dict[str, str]:
        """Debug environment and return diagnostic information"""
        diagnostics = {}
        
        # Check miniwdl
        miniwdl_path = os.path.join(self.czid_workflows_path, ".venv", "bin", "miniwdl")
        diagnostics["miniwdl_exists"] = str(os.path.exists(miniwdl_path))
        
        # Check storage directories
        if os.path.isabs(self.miniwdl_storage_dir):
            storage_base = self.miniwdl_storage_dir
        else:
            storage_base = os.path.join(self.czid_workflows_path, self.miniwdl_storage_dir)
        
        cache_dir = os.path.join(storage_base, "download_cache")
        work_dir = os.path.join(storage_base, "work")
        
        diagnostics["miniwdl_storage_base"] = storage_base
        diagnostics["cache_dir"] = cache_dir
        diagnostics["work_dir"] = work_dir
        diagnostics["cache_dir_exists"] = str(os.path.exists(cache_dir))
        diagnostics["work_dir_exists"] = str(os.path.exists(work_dir))
        diagnostics["download_cache_get"] = "true"
        diagnostics["download_cache_put"] = "true"
        
        # Check workflow files
        workflow_types = ["short-read-mngs", "consensus-genome"]
        for workflow_type in workflow_types:
            wdl_file = os.path.join(self.czid_workflows_path, "workflows", workflow_type, "local_driver.wdl")
            diagnostics[f"{workflow_type}_wdl_exists"] = str(os.path.exists(wdl_file))

        input_file = os.path.join(self.czid_workflows_path, self.miniwdl_input_file)
        diagnostics["input_file_exists"] = str(os.path.exists(input_file))
        
        # Check Docker
        try:
            result = subprocess.run(
                ["docker", "info"],
                capture_output=True,
                text=True,
                check=True
            )
            diagnostics["docker_running"] = "true"
        except (subprocess.CalledProcessError, FileNotFoundError):
            diagnostics["docker_running"] = "false"
        
        # Check Docker images
        try:
            result = subprocess.run(
                ["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"],
                capture_output=True,
                text=True,
                check=True
            )
            diagnostics["docker_images"] = result.stdout.strip()
        except (subprocess.CalledProcessError, FileNotFoundError):
            diagnostics["docker_images"] = "error"
        
        return diagnostics