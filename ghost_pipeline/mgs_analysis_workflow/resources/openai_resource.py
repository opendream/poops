import os
import json
import time
import threading
import hashlib
from datetime import datetime, timedelta
from dagster import ConfigurableResource, resource
from openai import OpenAI
from typing import Optional, Union, List, Dict, Any

try:
    import tiktoken
    TIKTOKEN_AVAILABLE = True
except ImportError:
    TIKTOKEN_AVAILABLE = False


class TokenBucketRateLimiter:
    """Token bucket rate limiter for controlling API request rates."""
    
    def __init__(self, requests_per_minute: int):
        """
        Initialize rate limiter.
        
        Args:
            requests_per_minute: Maximum requests allowed per minute
        """
        self.requests_per_minute = requests_per_minute
        self.tokens = requests_per_minute  # Start with full bucket
        self.max_tokens = requests_per_minute
        self.refill_rate = requests_per_minute / 60.0  # tokens per second
        self.last_refill = time.time()
        self.lock = threading.Lock()
    
    def acquire(self, tokens: int = 1) -> float:
        """
        Acquire tokens from the bucket.
        
        Args:
            tokens: Number of tokens to acquire
            
        Returns:
            Time to wait before the request can proceed (0 if immediate)
        """
        with self.lock:
            now = time.time()
            # Refill tokens based on elapsed time
            elapsed = now - self.last_refill
            self.tokens = min(self.max_tokens, self.tokens + elapsed * self.refill_rate)
            self.last_refill = now
            
            if self.tokens >= tokens:
                self.tokens -= tokens
                return 0.0  # No wait needed
            else:
                # Calculate wait time needed
                tokens_needed = tokens - self.tokens
                wait_time = tokens_needed / self.refill_rate
                return wait_time
    
    def wait_and_acquire(self, tokens: int = 1):
        """
        Wait if necessary and then acquire tokens.
        
        Args:
            tokens: Number of tokens to acquire
        """
        wait_time = self.acquire(tokens)
        if wait_time > 0:
            time.sleep(wait_time)
            # Try again after waiting
            self.acquire(tokens)


class LLMResponseCache:
    """In-memory cache for LLM responses with TTL support."""
    
    def __init__(self, ttl_hours: int = 24):
        """
        Initialize response cache.
        
        Args:
            ttl_hours: Time-to-live for cached responses in hours
        """
        self.ttl_hours = ttl_hours
        self.cache = {}  # cache_key -> (response, timestamp)
        self.lock = threading.Lock()
    
    def _generate_cache_key(self, detection_data: Dict[str, Any], is_unknown_workflow: bool) -> str:
        """
        Generate cache key based on pathogen characteristics.
        
        Args:
            detection_data: Detection data dictionary
            is_unknown_workflow: Whether this is unknown pathogen workflow
            
        Returns:
            Cache key string
        """
        if is_unknown_workflow:
            # For unknown pathogen workflow, use BLAST results for caching
            blast_data = detection_data.get('BLAST', {})
            cache_components = {
                'workflow': 'unknown',
                'species': blast_data.get('Species', ''),
                'tax_id': blast_data.get('TaxID', ''),
                'identity': round(blast_data.get('Identity', 0), 1),  # Round to reduce cache key variation
                'coverage': round(blast_data.get('Coverage', 0), 1),
                'confidence': blast_data.get('Confidence', ''),
                # Use metrics but round to reduce variation
                'nt_reads_range': self._categorize_read_count(detection_data.get('Metrics', {}).get('NT_Reads', 0)),
                'nt_rpm_range': self._categorize_rpm(detection_data.get('Metrics', {}).get('NT_RPM', 0))
            }
        else:
            # For known pathogen workflow, use taxonomic and metric data
            cache_components = {
                'workflow': 'known',
                'taxon': detection_data.get('Taxon', ''),
                'nt_reads_range': self._categorize_read_count(detection_data.get('NT_ReadCount', 0)),
                'nt_rpm_range': self._categorize_rpm(detection_data.get('NT_RPM', 0)),
                'nr_reads_range': self._categorize_read_count(detection_data.get('NR_ReadCount', 0)),
                'nr_rpm_range': self._categorize_rpm(detection_data.get('NR_RPM', 0)),
                'z_score_range': self._categorize_z_score(detection_data.get('Z_Score', 0)),
                'category': detection_data.get('Category', '')
            }
        
        # Create deterministic hash from cache components
        cache_string = json.dumps(cache_components, sort_keys=True)
        return hashlib.md5(cache_string.encode()).hexdigest()
    
    def _categorize_read_count(self, count: int) -> str:
        """Categorize read count into ranges to reduce cache key variation."""
        if count < 10:
            return 'very_low'
        elif count < 50:
            return 'low'
        elif count < 200:
            return 'medium'
        elif count < 1000:
            return 'high'
        else:
            return 'very_high'
    
    def _categorize_rpm(self, rpm: float) -> str:
        """Categorize RPM into ranges to reduce cache key variation."""
        if rpm < 1:
            return 'very_low'
        elif rpm < 10:
            return 'low'
        elif rpm < 100:
            return 'medium'
        elif rpm < 1000:
            return 'high'
        else:
            return 'very_high'
    
    def _categorize_z_score(self, z_score: float) -> str:
        """Categorize Z-score into ranges."""
        if z_score < 2:
            return 'low'
        elif z_score < 5:
            return 'medium'
        elif z_score < 10:
            return 'high'
        else:
            return 'very_high'
    
    def get(self, detection_data: Dict[str, Any], is_unknown_workflow: bool) -> Optional[Dict]:
        """
        Get cached response if available and not expired.
        
        Args:
            detection_data: Detection data dictionary
            is_unknown_workflow: Whether this is unknown pathogen workflow
            
        Returns:
            Cached response or None if not found/expired
        """
        cache_key = self._generate_cache_key(detection_data, is_unknown_workflow)
        
        with self.lock:
            if cache_key in self.cache:
                response, timestamp = self.cache[cache_key]
                
                # Check if cache entry is still valid
                if datetime.now() - timestamp < timedelta(hours=self.ttl_hours):
                    return response.copy()  # Return copy to avoid mutations
                else:
                    # Remove expired entry
                    del self.cache[cache_key]
        
        return None
    
    def set(self, detection_data: Dict[str, Any], is_unknown_workflow: bool, response: Dict):
        """
        Cache response for the given detection data.
        
        Args:
            detection_data: Detection data dictionary
            is_unknown_workflow: Whether this is unknown pathogen workflow
            response: Response to cache
        """
        cache_key = self._generate_cache_key(detection_data, is_unknown_workflow)
        
        with self.lock:
            self.cache[cache_key] = (response.copy(), datetime.now())
    
    def clear_expired(self):
        """Remove all expired cache entries."""
        with self.lock:
            current_time = datetime.now()
            expired_keys = [
                key for key, (_, timestamp) in self.cache.items()
                if current_time - timestamp >= timedelta(hours=self.ttl_hours)
            ]
            for key in expired_keys:
                del self.cache[key]
    
    def get_stats(self) -> Dict[str, int]:
        """Get cache statistics."""
        with self.lock:
            return {
                'total_entries': len(self.cache),
                'known_workflow_entries': sum(1 for key in self.cache.keys() if 'known' in key),
                'unknown_workflow_entries': sum(1 for key in self.cache.keys() if 'unknown' in key)
            }
from ..models.llm_response_models import (
    KnownPathogenAnalysis,
    KnownPathogenBatchResponse,
    UnknownPathogenAnalysis,
    UnknownPathogenBatchResponse,
    SingleDetectionResponse,
    BatchResponse
)


class OpenAIResource(ConfigurableResource):
    """Resource for interacting with OpenAI API for pathogen classification with dynamic batch sizing."""

    api_key: Optional[str] = None
    model: str = "o3-mini"
    max_concurrent_requests: int = 5
    max_detections_per_batch: int = 10
    
    # Phase 2: Dynamic batch sizing configuration
    max_tokens_per_batch: int = 120000  # Conservative limit for o3-mini
    token_buffer_percent: float = 0.15  # 15% buffer for response tokens
    enable_dynamic_batching: bool = True
    
    # Phase 3: Rate limiting configuration
    requests_per_minute: int = 30  # Conservative rate limit for o3-mini
    enable_parallel_unknown: bool = True
    
    # Phase 4: Response caching configuration
    enable_caching: bool = True
    cache_ttl_hours: int = 24  # Cache responses for 24 hours
    
    def setup_for_execution(self, context):
        """Initialize token encoding for dynamic batching and rate limiter."""
        super().setup_for_execution(context)
        self._initialize_components()
        return self
    
    def _initialize_components(self):
        """Initialize all components (tokenizer, rate limiter, cache)."""
        # Initialize tokenizer
        if self.enable_dynamic_batching and TIKTOKEN_AVAILABLE:
            try:
                self._tokenizer = tiktoken.encoding_for_model(self.model)
            except KeyError:
                # Fallback for models not in tiktoken
                self._tokenizer = tiktoken.get_encoding("cl100k_base")
        else:
            self._tokenizer = None
            
        # Phase 3: Initialize rate limiter
        self._rate_limiter = TokenBucketRateLimiter(self.requests_per_minute)
        
        # Phase 4: Initialize response cache
        if self.enable_caching:
            self._response_cache = LLMResponseCache(self.cache_ttl_hours)
        else:
            self._response_cache = None
    
    def _ensure_initialized(self):
        """Ensure components are initialized (lazy initialization)."""
        if not hasattr(self, '_tokenizer'):
            self._initialize_components()

    def create_client(self) -> OpenAI:
        """Create OpenAI client with configuration."""
        api_key = self.api_key or os.getenv("OPENAI_API_KEY")
        if not api_key:
            raise ValueError("OpenAI API key must be provided via config or OPENAI_API_KEY environment variable")

        return OpenAI(api_key=api_key)
    
    def get_rate_limiter(self) -> TokenBucketRateLimiter:
        """Get the rate limiter instance."""
        self._ensure_initialized()
        return self._rate_limiter
    
    def get_cache_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        self._ensure_initialized()
        if self._response_cache:
            stats = self._response_cache.get_stats()
            stats['caching_enabled'] = True
            stats['ttl_hours'] = self.cache_ttl_hours
            return stats
        else:
            return {'caching_enabled': False}
    
    def clear_cache(self):
        """Clear the response cache."""
        self._ensure_initialized()
        if self._response_cache:
            self._response_cache.cache.clear()
    
    def clear_expired_cache(self):
        """Clear expired cache entries."""
        self._ensure_initialized()
        if self._response_cache:
            self._response_cache.clear_expired()

    def analyze_pathogen(self, system_prompt: str, detection_data: dict) -> dict:
        """
        Analyze a pathogen detection using OpenAI Responses API with structured output and caching.

        Args:
            system_prompt: The system prompt containing analysis instructions
            detection_data: Dictionary containing pathogen detection metrics

        Returns:
            Dictionary with classification results
        """
        self._ensure_initialized()
        
        # Phase 4: Check cache first
        is_unknown_workflow = 'BLAST' in detection_data
        
        if self._response_cache:
            cached_response = self._response_cache.get(detection_data, is_unknown_workflow)
            if cached_response:
                return cached_response
        
        client = self.create_client()

        # Format the input message with detection data
        input_message = f"""Please analyze the following viral detection:

Taxonomic Assignment: {detection_data.get('Taxon', 'Unknown')}
NT Read Count: {detection_data.get('NT_ReadCount', 0)}
NT RPM: {detection_data.get('NT_RPM', 0)}
NT Contigs: {detection_data.get('NT_Contigs', 0)}
NR Read Count: {detection_data.get('NR_ReadCount', 0)}
NR RPM: {detection_data.get('NR_RPM', 0)}
NR Contigs: {detection_data.get('NR_Contigs', 0)}
Z Score: {detection_data.get('Z_Score', 0)}
Alignment Metrics:
  - Percent Identity: {detection_data.get('AlignmentMetrics', {}).get('PercentIdentity', 0)}%
  - Alignment Length: {detection_data.get('AlignmentMetrics', {}).get('AlignmentLength', 0)}bp
Sample Metadata:
  - Sample Name: {detection_data.get('SampleMetadata', {}).get('SampleName', 'Unknown')}
  - Base Sample: {detection_data.get('SampleMetadata', {}).get('BaseSample', 'Unknown')}
  - Library Prep: {detection_data.get('SampleMetadata', {}).get('LibraryPrep', 'Unknown')}

Note: Coverage statistics, negative control presence, and virulence genes are not available in this pipeline.

Please provide your analysis in the JSON format specified in the prompt."""

        # Try using structured output first, fall back to unstructured if needed
        try:
            # Determine if this is an unknown pathogen workflow based on detection data
            if 'BLAST' in detection_data:
                response_model = UnknownPathogenAnalysis
            else:
                response_model = KnownPathogenAnalysis

            response = client.beta.responses.parse(
                model=self.model,
                instructions=system_prompt,
                input=input_message,
                response_model=response_model
            )

            result = response.parsed.model_dump()
            
            # Phase 4: Cache the result
            if self._response_cache:
                self._response_cache.set(detection_data, is_unknown_workflow, result)
            
            return result
            
        except Exception as e:
            # Fall back to unstructured responses if structured parsing fails
            # Phase 3: Apply rate limiting for fallback call too
            self._rate_limiter.wait_and_acquire()
            
            response = client.responses.create(
                model=self.model,
                instructions=system_prompt,
                input=input_message
            )

            import json
            result = json.loads(response.output_text)
            
            # Phase 4: Cache the result
            if self._response_cache:
                self._response_cache.set(detection_data, is_unknown_workflow, result)
            
            return result

    def analyze_pathogen_batch(self, system_prompt: str, detection_batch: list, context=None) -> list:
        """
        Analyze multiple pathogen detections with dynamic batch processing.

        Args:
            system_prompt: The system prompt containing analysis instructions
            detection_batch: List of detection data dictionaries
            context: Optional context for logging

        Returns:
            List of analysis results, one per detection
        """
        self._ensure_initialized()
        client = self.create_client()

        # Phase 2: Dynamic batch sizing based on token count
        if self.enable_dynamic_batching and self._tokenizer and len(detection_batch) > 1:
            return self._analyze_batch_with_dynamic_sizing(client, system_prompt, detection_batch, context)
        
        # Check if this is the unknown pathogen workflow (simplified format)
        if detection_batch and 'BLAST' in detection_batch[0]:
            return self._analyze_unknown_pathogen_batch(client, system_prompt, detection_batch, context)
        else:
            return self._analyze_known_pathogen_batch(client, system_prompt, detection_batch)

    def _analyze_known_pathogen_batch(self, client, system_prompt: str, detection_batch: list) -> list:
        """Analyze known pathogen detections with structured output."""
        # Format the input message with all detections
        input_message = f"Please analyze the following {len(detection_batch)} viral detections:\n\n"

        for i, detection_data in enumerate(detection_batch, 1):
            input_message += f"""Detection #{i}:
Taxonomic Assignment: {detection_data.get('Taxon', 'Unknown')}
NT Read Count: {detection_data.get('NT_ReadCount', 0)}
NT RPM: {detection_data.get('NT_RPM', 0)}
NT Contigs: {detection_data.get('NT_Contigs', 0)}
NR Read Count: {detection_data.get('NR_ReadCount', 0)}
NR RPM: {detection_data.get('NR_RPM', 0)}
NR Contigs: {detection_data.get('NR_Contigs', 0)}
Z Score: {detection_data.get('Z_Score', 0)}
Alignment Metrics:
  - Percent Identity: {detection_data.get('AlignmentMetrics', {}).get('PercentIdentity', 0)}%
  - Alignment Length: {detection_data.get('AlignmentMetrics', {}).get('AlignmentLength', 0)}bp
Sample Metadata:
  - Sample Name: {detection_data.get('SampleMetadata', {}).get('SampleName', 'Unknown')}
  - Base Sample: {detection_data.get('SampleMetadata', {}).get('BaseSample', 'Unknown')}
  - Library Prep: {detection_data.get('SampleMetadata', {}).get('LibraryPrep', 'Unknown')}

"""

        input_message += """Note: Coverage statistics, negative control presence, and virulence genes are not available in this pipeline.

Please provide your analysis as a JSON array where each element corresponds to the detection number above, following the format specified in the prompt."""

        # Try using structured output first, fall back to unstructured if needed
        try:
            # Phase 3: Apply rate limiting before API call
            self._rate_limiter.wait_and_acquire()
            
            # Use appropriate response model based on batch size
            if len(detection_batch) == 1:
                response_model = KnownPathogenAnalysis
            else:
                response_model = KnownPathogenBatchResponse

            response = client.beta.responses.parse(
                model=self.model,
                instructions=system_prompt,
                input=input_message,
                response_model=response_model
            )

            # Handle both single and batch responses
            if len(detection_batch) == 1:
                return [response.parsed.model_dump()]
            else:
                return [detection.model_dump() for detection in response.parsed.detections]
                
        except Exception as e:
            # Fall back to unstructured responses if structured parsing fails
            # Phase 3: Apply rate limiting for fallback call too
            self._rate_limiter.wait_and_acquire()
            
            response = client.responses.create(
                model=self.model,
                instructions=system_prompt,
                input=input_message
            )

            import json
            result = json.loads(response.output_text)

            # Handle both array and object with 'detections' key
            if isinstance(result, list):
                return result
            elif isinstance(result, dict) and 'detections' in result:
                return result['detections']
            else:
                # Fallback: try to extract array from any key
                for key, value in result.items():
                    if isinstance(value, list):
                        return value
                return [result]  # Single result wrapped in array

    def _analyze_unknown_pathogen_batch(self, client, system_prompt: str, detection_batch: list, context=None) -> list:
        """Analyze unknown pathogen detections with structured output."""
        # Detailed format for unknown pathogen workflow as specified in the prompt
        user_message = f"Please analyze the following {len(detection_batch)} BLAST-identified unknown pathogen detections:\n\n"

        # Convert batch data to JSON format expected by the prompt
        import json
        detections_json = []

        for i, detection_data in enumerate(detection_batch, 1):
            blast_data = detection_data.get('BLAST', {})
            metrics = detection_data.get('Metrics', {})
            detection_context = detection_data.get('Context', {})
            blast_details = detection_data.get('BLASTDetails', {})

            # Structure data according to unknown pathogen prompt format
            detection_json = {
                "DetectionNumber": i,
                "SampleName": detection_data.get('Sample', 'Unknown'),
                "ContigAnalysis": {
                    "TotalContigs": 1,
                    "ContigDetails": [{
                        "ContigID": detection_data.get('Contig', 'Unknown'),
                        "TopBLASTHit": {
                            "Species": blast_data.get('Species', 'Unknown'),
                            "TaxonomyID": str(blast_data.get('TaxID', 'Unknown')),
                            "PercentIdentity": blast_data.get('Identity', 0),
                            "AlignmentLength": blast_data.get('AlignmentLength', 0),
                            "QueryCoverage": blast_data.get('Coverage', 0),
                            "EValue": str(blast_data.get('EValue', 'N/A')),
                            "BitScore": blast_data.get('BitScore', 0),
                            "QueryStart": blast_data.get('QueryStart', 'N/A'),
                            "QueryEnd": blast_data.get('QueryEnd', 'N/A'),
                            "SubjectStart": blast_data.get('SubjectStart', 'N/A'),
                            "SubjectEnd": blast_data.get('SubjectEnd', 'N/A'),
                            "Mismatches": blast_data.get('Mismatches', 'N/A'),
                            "GapOpens": blast_data.get('GapOpens', 'N/A')
                        },
                        "OriginalTaxID": str(blast_details.get('OriginalTaxID', 'Unknown')),
                        "AssignmentConfidence": blast_data.get('Confidence', 'Unknown')
                    }]
                },
                "MetagenomicQuantification": {
                    "NT_ReadCount": metrics.get('NT_Reads', 0),
                    "NT_RPM": metrics.get('NT_RPM', 0),
                    "NT_Contigs": metrics.get('NT_Contigs', 0),
                    "NR_ReadCount": metrics.get('NR_Reads', 0),
                    "NR_RPM": metrics.get('NR_RPM', 0),
                    "NR_Contigs": metrics.get('NR_Contigs', 0),
                    "Z_Score": metrics.get('Z_Score', 0)
                },
                "ControlAndContext": {
                    "NegativeControlStatus": "Absent" if detection_context.get('WaterControl', 'No') == 'No' else "Present",
                    "SampleMetadata": {
                        "HostSpecies": detection_context.get('Host', 'Unknown'),
                        "GeographicLocation": detection_context.get('Location', 'Unknown'),
                        "SampleType": detection_context.get('SampleType', 'Unknown')
                    },
                    "PipelineWorkflow": "Unknown Pathogen Workflow"
                }
            }
            detections_json.append(detection_json)

        user_message += json.dumps(detections_json, indent=2)
        user_message += "\n\nPlease provide your analysis following the structured format specified in the prompt. If analyzing multiple detections, return a JSON object with a 'detections' key containing an array of analysis objects, one per detection."

        # Try using structured output first, fall back to unstructured if needed
        try:
            # Phase 3: Apply rate limiting before API call
            self._rate_limiter.wait_and_acquire()
            
            # Use appropriate response model based on batch size
            if len(detection_batch) == 1:
                response_model = UnknownPathogenAnalysis
            else:
                response_model = UnknownPathogenBatchResponse

            response = client.beta.responses.parse(
                model=self.model,
                instructions=system_prompt,
                input=user_message,
                response_model=response_model
            )

            # Handle both single and batch responses
            if len(detection_batch) == 1:
                return [response.parsed.model_dump()]
            else:
                return [detection.model_dump() for detection in response.parsed.detections]

        except Exception as e:
            # Check for specific structured parsing errors first
            error_str = str(e)
            
            # If structured parsing fails, try unstructured fallback
            try:
                # Phase 3: Apply rate limiting for fallback call too
                self._rate_limiter.wait_and_acquire()
                
                response = client.responses.create(
                    model=self.model,
                    instructions=system_prompt,
                    input=user_message
                )

                import json
                result = json.loads(response.output_text)
                
                # Handle the response based on number of detections
                if len(detection_batch) == 1:
                    # Single detection - the result itself is the analysis
                    return [result]
                else:
                    # Multiple detections - look for array in response
                    if isinstance(result, list):
                        return result
                    elif isinstance(result, dict):
                        # Check for 'detections' key
                        if 'detections' in result and isinstance(result['detections'], list):
                            return result['detections']
                        # Check for 'analyses' key
                        elif 'analyses' in result and isinstance(result['analyses'], list):
                            return result['analyses']
                        # Check for numeric keys (detection_1, detection_2, etc.)
                        detections = []
                        for i in range(1, len(detection_batch) + 1):
                            key = f"detection_{i}"
                            if key in result:
                                detections.append(result[key])
                        if detections:
                            return detections
                        # Fallback: try to find any list in the result
                        for key, value in result.items():
                            if isinstance(value, list) and len(value) == len(detection_batch):
                                return value
                    # If all else fails, wrap single result in array
                    return [result]
                    
            except Exception as fallback_error:
                # If both structured and unstructured fail, log and re-raise
                if "invalid_prompt" in error_str.lower() and context:
                    # Build comprehensive debug message
                    debug_lines = [
                        "=== INVALID_PROMPT ERROR DEBUGGING ===",
                        f"Structured parsing error: {error_str}",
                        f"Unstructured fallback error: {str(fallback_error)}",
                        f"Model used: {self.model}",
                        f"Number of detections in batch: {len(detection_batch)}",
                        f"System prompt length: {len(system_prompt)} characters",
                        f"System prompt preview (first 200 chars): {system_prompt[:200]}...",
                        f"User message length: {len(user_message)} characters",
                        f"User message preview (first 500 chars):",
                        user_message[:500],
                        "...",
                        f"User message ending (last 200 chars): {user_message[-200:]}",
                        "",
                        "Detection details:"
                    ]

                    for i, detection in enumerate(detection_batch):
                        blast_data = detection.get('BLAST', {})
                        species = blast_data.get('Species', 'Unknown')
                        taxid = blast_data.get('TaxID', 'Unknown')
                        sample = detection.get('Sample', 'Unknown')
                        debug_lines.append(f"  Detection {i+1}: Sample={sample}, Species={species}, TaxID={taxid}")

                    # Try to extract response ID if available
                    if hasattr(e, 'response') and hasattr(e.response, 'headers'):
                        request_id = e.response.headers.get('x-request-id', 'Not available')
                        debug_lines.append(f"OpenAI Request ID: {request_id}")

                    debug_lines.append("=== END DEBUGGING INFO ===")

                    # Log as single message
                    context.log.error("\n".join(debug_lines))

                # Re-raise the original structured parsing exception
                raise e
    
    def _analyze_batch_with_dynamic_sizing(self, client, system_prompt: str, detection_batch: list, context=None) -> list:
        """
        Analyze batch with dynamic sizing based on token counting.
        
        Args:
            client: OpenAI client instance
            system_prompt: System prompt
            detection_batch: List of detections to analyze
            context: Optional context for logging
            
        Returns:
            List of analysis results
        """
        # Components should already be initialized from the calling method
        # Determine workflow type
        is_unknown_workflow = detection_batch and 'BLAST' in detection_batch[0]
        
        # Calculate dynamic batch sizes
        optimized_batches = self._calculate_dynamic_batches(system_prompt, detection_batch, is_unknown_workflow, context)
        
        if context:
            batch_sizes = [len(batch) for batch in optimized_batches]
            avg_batch_size = sum(batch_sizes) / len(batch_sizes) if batch_sizes else 0
            context.log.info(f"Dynamic batching: {len(optimized_batches)} batches, avg size: {avg_batch_size:.1f}, sizes: {batch_sizes}")
        
        # Process each optimized batch
        all_results = []
        for i, batch in enumerate(optimized_batches):
            if is_unknown_workflow:
                batch_results = self._analyze_unknown_pathogen_batch(client, system_prompt, batch, context)
            else:
                batch_results = self._analyze_known_pathogen_batch(client, system_prompt, batch)
            all_results.extend(batch_results)
            
        return all_results
    
    def _calculate_dynamic_batches(self, system_prompt: str, detection_batch: list, is_unknown_workflow: bool, context=None) -> List[List[Dict]]:
        """
        Calculate optimal batch sizes based on token counting.
        
        Args:
            system_prompt: System prompt
            detection_batch: List of detections
            is_unknown_workflow: Whether this is unknown pathogen workflow
            context: Optional context for logging
            
        Returns:
            List of optimized batches
        """
        if not self._tokenizer:
            # Fallback to static batching
            batch_size = min(self.max_detections_per_batch, len(detection_batch))
            return [detection_batch[i:i + batch_size] for i in range(0, len(detection_batch), batch_size)]
        
        # Calculate base prompt tokens
        system_tokens = len(self._tokenizer.encode(system_prompt))
        
        # Calculate buffer for response tokens
        max_input_tokens = int(self.max_tokens_per_batch * (1 - self.token_buffer_percent))
        available_tokens = max_input_tokens - system_tokens
        
        if context:
            context.log.info(f"Token budget: {self.max_tokens_per_batch} total, {system_tokens} system, {available_tokens} available for detections")
        
        # Build batches dynamically
        batches = []
        current_batch = []
        current_tokens = 0
        
        for detection in detection_batch:
            # Estimate tokens for this detection
            detection_tokens = self._estimate_detection_tokens(detection, is_unknown_workflow)
            
            # Check if adding this detection would exceed token limit
            if current_batch and (current_tokens + detection_tokens > available_tokens):
                # Finalize current batch
                batches.append(current_batch)
                current_batch = [detection]
                current_tokens = detection_tokens
            else:
                # Add to current batch
                current_batch.append(detection)
                current_tokens += detection_tokens
                
            # Also respect max detections per batch as hard limit
            if len(current_batch) >= self.max_detections_per_batch:
                batches.append(current_batch)
                current_batch = []
                current_tokens = 0
        
        # Add final batch if not empty
        if current_batch:
            batches.append(current_batch)
            
        if context:
            token_usage = [self._estimate_batch_tokens(batch, system_tokens, is_unknown_workflow) for batch in batches]
            context.log.info(f"Batch token usage: {token_usage} (max: {self.max_tokens_per_batch})")
            
        return batches
    
    def _estimate_detection_tokens(self, detection: Dict[str, Any], is_unknown_workflow: bool) -> int:
        """
        Estimate token count for a single detection.
        
        Args:
            detection: Detection data dictionary
            is_unknown_workflow: Whether this is unknown pathogen workflow
            
        Returns:
            Estimated token count
        """
        if not self._tokenizer:
            # Rough estimate: unknown workflow ~300 tokens, known workflow ~150 tokens
            return 300 if is_unknown_workflow else 150
            
        # Convert detection to string representation similar to what goes in the prompt
        if is_unknown_workflow:
            # More detailed format for unknown pathogen workflow
            detection_str = json.dumps(detection, indent=2)
        else:
            # Simpler format for known pathogen workflow
            detection_str = f"""
Taxon: {detection.get('Taxon', '')}
NT_ReadCount: {detection.get('NT_ReadCount', 0)}
NT_RPM: {detection.get('NT_RPM', 0)}
Sample: {detection.get('SampleMetadata', {}).get('SampleName', '')}
"""
        
        return len(self._tokenizer.encode(detection_str))
    
    def _estimate_batch_tokens(self, batch: List[Dict], system_tokens: int, is_unknown_workflow: bool) -> int:
        """
        Estimate total token count for a batch.
        
        Args:
            batch: List of detections in batch
            system_tokens: Token count for system prompt
            is_unknown_workflow: Whether this is unknown pathogen workflow
            
        Returns:
            Estimated total token count
        """
        detection_tokens = sum(self._estimate_detection_tokens(det, is_unknown_workflow) for det in batch)
        
        # Add overhead for batch formatting (JSON structure, etc.)
        batch_overhead = 50 + (len(batch) * 20)  # Base overhead plus per-detection overhead
        
        return system_tokens + detection_tokens + batch_overhead


@resource(config_schema={
    "api_key": str, 
    "model": str,
    "max_tokens_per_batch": int,
    "token_buffer_percent": float,
    "enable_dynamic_batching": bool,
    "requests_per_minute": int,
    "enable_parallel_unknown": bool,
    "enable_caching": bool,
    "cache_ttl_hours": int
})
def openai_resource(context):
    """Legacy resource definition for backward compatibility."""
    return OpenAIResource(
        api_key=context.resource_config.get("api_key"),
        model=context.resource_config.get("model", "o3-mini"),
        max_tokens_per_batch=context.resource_config.get("max_tokens_per_batch", 120000),
        token_buffer_percent=context.resource_config.get("token_buffer_percent", 0.15),
        enable_dynamic_batching=context.resource_config.get("enable_dynamic_batching", True),
        requests_per_minute=context.resource_config.get("requests_per_minute", 30),
        enable_parallel_unknown=context.resource_config.get("enable_parallel_unknown", True),
        enable_caching=context.resource_config.get("enable_caching", True),
        cache_ttl_hours=context.resource_config.get("cache_ttl_hours", 24)
    )
