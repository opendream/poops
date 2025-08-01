from dagster import DynamicPartitionsDefinition

# Custom partitioning strategy for CZID workflow
# Using dynamic partitions to handle FASTQ run directories as they appear
fastq_run_partitions = DynamicPartitionsDefinition(name="fastq_run_partitions")