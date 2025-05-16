from dagster import job

from .ops.taxonomic_data_integration import integrate_taxonomic_csvs


# Define the job for integrating taxonomic data
@job
def taxonomic_data_integration_job():
    integrate_taxonomic_csvs()