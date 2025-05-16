# Dagster 101: Introduction for poops_middleware Users

This document is intended for users who are new to Dagster and want to understand the basics before working with the `poops_middleware` project.

## What is Dagster?

Dagster is an open-source data orchestrator for machine learning, analytics, and ETL. It helps you build, run, and monitor data pipelines with a focus on modularity, testability, and observability.

## Key Concepts

### 1. **Pipelines**

A pipeline is a collection of computations (called solids or ops) that transform data. In Dagster, pipelines define the flow of data and dependencies between steps.

### 2. **Ops (formerly Solids)**

Ops are the building blocks of a pipeline. Each op is a Python function that performs a specific task, such as reading a file, transforming data, or writing output.

### 3. **Jobs**

A job is a specific run configuration of a pipeline. It defines which ops to run, with what resources, and how they are scheduled or triggered.

### 4. **Resources**

Resources are external systems or services (like databases, APIs, or file systems) that ops interact with. Resources are configured and injected into ops as needed.

### 5. **Sensors**

Sensors are used to monitor external events (like new files in a directory) and trigger jobs automatically when those events occur.

### 6. **Assets**

Assets represent persistent data objects (like tables or files) that are produced and consumed by ops. Dagster can track asset lineage and freshness.

## How does poops_middleware use Dagster?

- The `poops_middleware` project organizes its data processing logic using Dagster's concepts:
  - **Ops**: Found in the `ops/` directory, these are the core data transformation functions.
  - **Jobs**: Defined in the `jobs/` directory, jobs specify which ops to run and how.
  - **Sensors**: Located in the `sensors/` directory, sensors watch for new data or changes and trigger jobs.
  - **Resources**: In the `resources/` directory, resources provide access to external data or services.
  - **Assets**: The `assets/` directory contains definitions for tracked data outputs.

## Typical Workflow

1. **A sensor detects new data** (e.g., a new CSV file in `samples/`).
2. **A job is triggered** to process the new data.
3. **Ops** within the job read, transform, and write data.
4. **Resources** are used to access files or databases as needed.
5. **Assets** are updated and tracked for lineage and freshness.

## Why use Dagster?

- **Modularity**: Code is organized into reusable, testable units.
- **Observability**: Dagster provides a UI to monitor runs, view logs, and track data lineage.
- **Automation**: Sensors and schedules automate data workflows.
- **Error Handling**: Built-in support for retries, alerts, and failure recovery.

## Further Reading

- [Dagster Documentation](https://docs.dagster.io/)
- [Dagster Concepts Overview](https://docs.dagster.io/concepts/overview)

---

This guide should help you get started with Dagster and understand how it powers the `poops_middleware` project. For more details, explore the codebase and the official Dagster docs.
