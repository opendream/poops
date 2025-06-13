from dagster import DynamicPartitionsDefinition

batch_partitions = DynamicPartitionsDefinition(name="batch")
llm_batch_partitions = DynamicPartitionsDefinition(name="llm_batch")
