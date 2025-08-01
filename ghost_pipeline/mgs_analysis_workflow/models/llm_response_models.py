"""
Pydantic models for LLM response parsing using OpenAI structured outputs.

These models define the expected structure for both known and unknown pathogen
workflow responses, ensuring consistent JSON output from the LLM.
"""

from typing import List, Optional, Literal, Union, Dict, Any
from pydantic import BaseModel, Field


# Known Pathogen Workflow Models
class KnownPathogenAnalysis(BaseModel):
    """Analysis result for a single microbe presence detection."""
    
    SampleName: str = Field(description="Name of the sample being analyzed")
    Taxon: str = Field(description="Taxonomic name of the detected microbe")
    PresentInControls: Literal["TRUE", "FALSE"] = Field(
        description="Whether the microbe was detected in negative controls"
    )
    ContaminationContext: str = Field(
        description="Assessment of contamination potential and context"
    )
    SequencingEvidence: str = Field(
        description="Summary of sequencing metrics and read support"
    )
    AlignmentQuality: Literal["High", "Moderate", "Low"] = Field(
        description="Quality assessment of sequence alignments"
    )
    ContextualSupport: str = Field(
        description="Assessment of biological context and host compatibility"
    )
    FinalCall: Literal["Present", "Not Detected", "Ambiguous"] = Field(
        description="Final determination of microbe presence"
    )
    Rationale: str = Field(
        description="Comprehensive rationale for the final determination"
    )


class KnownPathogenBatchResponse(BaseModel):
    """Response container for multiple known pathogen analyses."""
    
    detections: List[KnownPathogenAnalysis] = Field(
        description="List of analyses for each detection in the batch"
    )


# Unknown Pathogen Workflow Models  
class UnknownPathogenAnalysis(BaseModel):
    """Analysis result for a single unknown pathogen detection."""
    
    SampleName: str = Field(description="Name of the sample being analyzed")
    
    # Contig Analysis Section
    ContigAnalysis: Dict[str, Any] = Field(
        description="Analysis of contigs including BLAST hit details"
    )
    
    # Taxon Summary Section  
    TaxonSummary: Dict[str, Any] = Field(
        description="Summary of taxon identification with confidence metrics"
    )
    
    # Detection Assessment Section
    DetectionAssessment: Dict[str, Any] = Field(
        description="Assessment of detection validity including contamination and quality"
    )
    
    # Pathogen Significance Section
    PathogenSignificance: Dict[str, Any] = Field(
        description="Assessment of pathogen significance and public health relevance"
    )
    
    # Final Classification Section
    FinalClassification: Dict[str, Any] = Field(
        description="Final classification with detection call and comprehensive rationale"
    )


class UnknownPathogenBatchResponse(BaseModel):
    """Response container for multiple unknown pathogen analyses."""
    
    detections: List[UnknownPathogenAnalysis] = Field(
        description="List of analyses for each detection in the batch"
    )


# Union types for convenience
SingleDetectionResponse = Union[KnownPathogenAnalysis, UnknownPathogenAnalysis]
BatchResponse = Union[KnownPathogenBatchResponse, UnknownPathogenBatchResponse]