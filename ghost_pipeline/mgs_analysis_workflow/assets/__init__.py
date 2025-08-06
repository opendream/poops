# Import the renamed asset
from .process_cz_data import process_cz_data
from .filter_taxon_data import filter_taxon_data
from .sequencing_summary_metrics import sequencing_summary_metrics

# Import pathogen classification assets
from .pathogen_classification import pathogen_classification_asset
from .filter_unknown_pathogens import filter_unknown_pathogens
from .filter_known_pathogens import filter_known_pathogens
from .negative_control_data import negative_control_data
from .ai_decision_known import ai_decision_known

# Import BLAST-related assets
from .contig_blast_executor import contig_blast_executor
from .contig_blast_results_filter import contig_blast_results_filter
from .ai_decision_unknown import ai_decision_unknown

# Import report generation asset
from .report_generator import report_generator

all_assets = [
    process_cz_data,
    sequencing_summary_metrics,
    filter_taxon_data,
    pathogen_classification_asset,
    filter_unknown_pathogens,
    filter_known_pathogens,
    negative_control_data,
    ai_decision_known,
    contig_blast_executor,
    contig_blast_results_filter,
    ai_decision_unknown,
    report_generator,
]
