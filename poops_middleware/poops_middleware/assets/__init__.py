# Import the renamed asset
from .combined_taxonomic_data import combined_taxonomic_data
from .filtered_species_data import filtered_species_data
from .merged_taxonomic_data import merged_taxonomic_data
from .sequencing_summary_metrics import sequencing_summary_metrics

all_assets = [
    combined_taxonomic_data,
    merged_taxonomic_data,
    sequencing_summary_metrics,
    filtered_species_data,
]
