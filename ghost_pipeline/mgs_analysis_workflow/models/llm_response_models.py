"""
Pydantic models for LLM response parsing using OpenAI structured outputs.

These models define the expected structure for both known and unknown pathogen
workflow responses, ensuring consistent JSON output from the LLM.
"""

from typing import List, Optional, Literal, Union, Dict, Any
from pydantic import BaseModel, Field


# Known Pathogen Workflow Models
class KnownPathogenAnalysis(BaseModel):
    """Analysis result for a single known pathogen detection."""
    
    SampleName: str = Field(description="Name of the sample being analyzed")
    Taxon: str = Field(description="Taxonomic name of the detected pathogen")
    ReadCount: int = Field(description="Total number of reads supporting the detection")
    AlignmentQuality: Literal["High", "Medium", "Low"] = Field(
        description="Quality assessment of sequence alignments"
    )
    ContaminationCheck: str = Field(
        description="Assessment of potential contamination sources"
    )
    ContextualMatch: str = Field(
        description="Evaluation of detection context against sample metadata"
    )
    PriorityPathogen: Literal["Yes", "No", "Unknown"] = Field(
        description="Whether this is a priority pathogen of concern"
    )
    PriorityPathogenRationale: str = Field(
        description="Explanation for priority pathogen classification"
    )
    FinalCall: Literal["True Positive", "False Positive", "Ambiguous"] = Field(
        description="Final classification of the detection"
    )
    Rationale: str = Field(
        description="Comprehensive rationale for the final classification"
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