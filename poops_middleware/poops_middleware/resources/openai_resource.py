import os
from dagster import ConfigurableResource, resource
from openai import OpenAI
from typing import Optional


class OpenAIResource(ConfigurableResource):
    """Resource for interacting with OpenAI API for pathogen classification."""
    
    api_key: Optional[str] = None
    model: str = "gpt-4-turbo-preview"
    temperature: float = 0.1
    max_tokens: int = 4000
    
    def create_client(self) -> OpenAI:
        """Create OpenAI client with configuration."""
        api_key = self.api_key or os.getenv("OPENAI_API_KEY")
        if not api_key:
            raise ValueError("OpenAI API key must be provided via config or OPENAI_API_KEY environment variable")
        
        return OpenAI(api_key=api_key)
    
    def analyze_pathogen(self, system_prompt: str, detection_data: dict) -> dict:
        """
        Analyze a pathogen detection using OpenAI API.
        
        Args:
            system_prompt: The system prompt containing analysis instructions
            detection_data: Dictionary containing pathogen detection metrics
            
        Returns:
            Dictionary with classification results
        """
        client = self.create_client()
        
        # Format the user message with detection data
        user_message = f"""Please analyze the following viral detection:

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

        response = client.chat.completions.create(
            model=self.model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_message}
            ],
            temperature=self.temperature,
            max_tokens=self.max_tokens,
            response_format={"type": "json_object"}
        )
        
        import json
        return json.loads(response.choices[0].message.content)
    
    def analyze_pathogen_batch(self, system_prompt: str, detection_batch: list) -> list:
        """
        Analyze multiple pathogen detections in a single API call.
        
        Args:
            system_prompt: The system prompt containing analysis instructions
            detection_batch: List of dictionaries containing pathogen detection metrics
            
        Returns:
            List of dictionaries with classification results
        """
        client = self.create_client()
        
        # Format the user message with all detections
        user_message = f"Please analyze the following {len(detection_batch)} viral detections:\n\n"
        
        for i, detection_data in enumerate(detection_batch, 1):
            user_message += f"""Detection #{i}:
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
        
        user_message += """Note: Coverage statistics, negative control presence, and virulence genes are not available in this pipeline.

Please provide your analysis as a JSON array where each element corresponds to the detection number above, following the format specified in the prompt."""

        response = client.chat.completions.create(
            model=self.model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_message}
            ],
            temperature=self.temperature,
            max_tokens=self.max_tokens,
            response_format={"type": "json_object"}
        )
        
        import json
        result = json.loads(response.choices[0].message.content)
        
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


@resource(config_schema={"api_key": str, "model": str, "temperature": float})
def openai_resource(context):
    """Legacy resource definition for backward compatibility."""
    return OpenAIResource(
        api_key=context.resource_config.get("api_key"),
        model=context.resource_config.get("model", "gpt-4-turbo-preview"),
        temperature=context.resource_config.get("temperature", 0.1)
    )