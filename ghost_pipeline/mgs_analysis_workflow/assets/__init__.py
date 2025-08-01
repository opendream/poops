# Import the renamed asset
from .combined_taxonomic_data import combined_taxonomic_data
from .filtered_species_data import filtered_species_data
from .sequencing_summary_metrics import sequencing_summary_metrics

# Import pathogen classification assets
from .pathogen_classification import pathogen_classification_asset
from .filtered_unknown_pathogen_asset import filtered_unknown_pathogen_asset
from .positive_detection_asset import positive_detection_asset
from .ai_decision import ai_decision

# Import BLAST-related assets
from .contig_blast_executor import contig_blast_executor
from .contig_blast_results_filter import contig_blast_results_filter
from .blast_to_ai_asset import blast_to_ai_asset

# Import report generation asset
from .report_generator import report_generator

all_assets = [
    combined_taxonomic_data,
    sequencing_summary_metrics,
    filtered_species_data,
    pathogen_classification_asset,
    filtered_unknown_pathogen_asset,
    positive_detection_asset,
    ai_decision,
    contig_blast_executor,
    contig_blast_results_filter,
    blast_to_ai_asset,
    report_generator,
]
