# Import the renamed asset
from .combined_taxonomic_data import combined_taxonomic_data
from .filtered_species_data import filtered_species_data
from .sequencing_summary_metrics import sequencing_summary_metrics

# Import BLAST-related assets
from .contig_blast_executor import contig_blast_executor
from .contig_blast_results_filter import contig_blast_results_filter
from .blast_to_ai_asset import blast_to_ai_asset

all_assets = [
    combined_taxonomic_data,
    sequencing_summary_metrics,
    filtered_species_data,
    contig_blast_executor,
    contig_blast_results_filter,
    blast_to_ai_asset,
]
