# NYC Taxi Intelligence

## Automated End-to-End Cloud Data Engineering Platform

NYC Taxi Intelligence is an end-to-end data engineering project designed to transform publicly available New York City taxi trip records into reliable, scalable and business-ready analytical datasets.

## Project Objective

The platform demonstrates the design and implementation of a production-style cloud data pipeline covering automated ingestion, distributed processing, cloud data warehousing, dimensional modeling, orchestration, data quality and business intelligence.

## Business Objectives

- Analyze taxi demand and passenger activity.
- Identify revenue trends and seasonal patterns.
- Evaluate pickup and drop-off location performance.
- Analyze trip duration, distance and fares.
- Understand payment methods and tipping behavior.
- Identify peak transportation demand periods.
- Support data-driven transportation planning.

## Proposed Data Scope

- Source: NYC Taxi and Limousine Commission
- Vehicle type: Yellow Taxi
- Initial target period: January–December 2024
- Source format: Parquet
- Processing strategy: Incremental batch processing

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Automated data ingestion |
| Google Cloud Storage | Cloud data lake |
| Apache Spark | Distributed data processing |
| Google BigQuery | Cloud data warehouse |
| dbt | Data transformation and dimensional modeling |
| Kestra | Workflow orchestration |
| Terraform | Infrastructure as code |
| Docker | Containerized execution |
| pytest | Automated Python testing |
| GitHub Actions | Continuous integration |
| Power BI | Business intelligence and visualization |

## Proposed Architecture

NYC TLC Data → Python Ingestion → GCS Bronze Layer → Apache Spark → GCS Silver Layer → BigQuery → dbt Gold Layer → Power BI

Kestra orchestrates the pipeline, while Terraform manages the cloud infrastructure.

## Engineering Principles

- Incremental data processing
- Idempotent pipeline execution
- Reproducible infrastructure
- Secure credential management
- Automated data quality validation
- Schema enforcement
- Error handling and recovery
- Cloud cost optimization
- Modular and maintainable code
- Comprehensive technical documentation

## Repository Structure

| Directory | Purpose |
|---|---|
| ingestion/ | Data extraction and ingestion |
| processing/ | Apache Spark transformations |
| terraform/ | Cloud infrastructure configuration |
| orchestration/ | Kestra workflow definitions |
| dbt/ | Analytical models and tests |
| tests/ | Automated testing |
| config/ | Project configuration |
| docs/ | Technical documentation |
| dashboards/ | Business intelligence assets |
| scripts/ | Operational utilities |
| reports/ | Pipeline validation reports |
| .github/workflows/ | CI/CD workflows |

## Project Status

Under active development.

Architecture, implementation details, performance benchmarks, deployment instructions and analytical results will be documented as development progresses.

## Author

Timothy Opaluwa

Data Engineering | Python | SQL | Cloud Computing | Data Analytics