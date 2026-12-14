# Environment Configuration

## Google Cloud

Configure Application Default Credentials:

    gcloud auth application-default login

Copy the root .env.example to .env and configure
your Google Cloud project, bucket and region.

Copy terraform/terraform.tfvars.example to
terraform/terraform.tfvars and supply your own values.

Review Terraform plans before applying infrastructure changes.

## Python Environments

Use Python 3.12 with two separate virtual environments:

- .venv: install requirements.txt
- .venv-dbt: install requirements-dbt.txt

The Spark execution environment additionally requires
Java 17, PySpark 4.0.3 and the appropriate connector JARs.

## dbt Configuration

Create a local profiles.yml with:

- Profile: nyc_taxi_analytics
- Target: portfolio
- Adapter: bigquery
- Authentication: oauth
- Project: your Google Cloud project
- Dataset: nyc_taxi_analytics
- Location: us-central1
- Threads: 4
- Maximum bytes billed: 1073741824

Review the hardcoded project references in the dbt
source definitions, target validation macro and Python
warehouse and validation utilities.

Adapt these references to your own environment while
preserving the target safety checks.

## Apache Airflow

Copy orchestration/.env.example to orchestration/.env.

Configure the local project path, credentials path,
dbt profile path and valid Airflow secrets.

The Airflow Dockerfile requires the locally built
nyc-taxi-spark:1.0 image containing Spark connector JARs.

Build the Airflow image from the repository root:

    docker build -f orchestration/Dockerfile -t nyc-taxi-airflow:1.0 .

The current DAG supports controlled historical replay.
It is not a fully automated production deployment.

## Power BI

The public repository includes four dashboard screenshots.

The original Power BI report is retained locally to
avoid exposing embedded connection information.

## Reproduction Limitations

This guide documents the essential configuration.
A complete deployment into a separate Google Cloud
project has not been independently verified.

Cloud resources and queries may incur charges.
