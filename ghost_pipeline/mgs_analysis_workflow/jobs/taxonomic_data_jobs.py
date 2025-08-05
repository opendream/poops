from dagster import AssetSelection, define_asset_job

from ..assets.process_cz_data import process_cz_data
from ..assets.filter_taxon_data import filter_taxon_data
from ..assets.virus_host_database import virus_host_raw_data
from ..assets.ai_decision_known import ai_decision_known
from ..assets.ai_decision_unknown import ai_decision_unknown
from ..assets.report_generator import report_generator

# Define an asset job that materializes the combined_taxonomic_data asset
# This job will now be partitioned by batch

taxonomic_data_integration_job = define_asset_job(
    name="taxonomic_data_integration_job",
    selection=AssetSelection.keys(
        "process_cz_data",
        "sequencing_summary_metrics", 
        "virus_host_raw_data",
        "known_pathogen_asset",
        "unknown_pathogen_asset",
        "ai_decision_known",
        "ai_decision_unknown",
        "report_generator",
    ).required_multi_asset_neighbors().downstream(),
)
