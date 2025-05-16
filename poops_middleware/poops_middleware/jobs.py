from dagster import job

from .ops.combine_samplings import combine_csvs


# Define the job
@job
def combine_sampling_csvs_job():
    combine_csvs()
