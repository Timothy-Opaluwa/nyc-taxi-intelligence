# NYC Taxi Intelligence

## End-to-End Cloud Data Engineering Portfolio Project

An end-to-end cloud data engineering platform that transforms
over 41 million New York City Yellow Taxi trip records into
validated, business-ready analytical datasets and interactive
Power BI reports.

The project demonstrates practical data engineering skills
across ingestion, distributed processing, cloud warehousing,
dimensional modeling, workflow orchestration, automated testing,
data quality monitoring and business intelligence.

## Project Results

| Metric | Result |
|---|---:|
| Source period | January - December 2024 |
| Warehouse records | 41,169,146 |
| 2024 analytical records | 41,169,090 |
| Accepted analytical records | 35,442,326 |
| Flagged analytical records | 5,726,764 |
| Acceptance rate | 86.09% |
| Total recorded trip charges | $1.145 billion |
| Total fare amount | $792.46 million |
| Total recorded tips | $136.18 million |
| Average fare | $19.25 |
| Average trip charge | $27.81 |
| Healthy publication months | 12 of 12 |
| Python analytics tests passed | 603 |
| dbt tests passed | 58 |
| Historical validation failures | 0 |
| Power BI report pages | 4 |

## Business Objectives

- Analyze taxi demand and seasonal patterns.
- Identify high-performing pickup locations.
- Evaluate recorded trip charges and fare trends.
- Understand payment methods and tipping behavior.
- Analyze trip distance and peak demand periods.
- Monitor data quality and warehouse publication completeness.

## Data Source

The project uses publicly available Yellow Taxi trip records
published by the NYC Taxi and Limousine Commission.

- Source: NYC TLC Trip Record Data
- Reporting period: January - December 2024
- Source format: Apache Parquet
- Reference data: NYC Taxi Zone Lookup
- Processing strategy: Incremental batch processing

Official source:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

## System Architecture

```mermaid
flowchart TD
    A[NYC TLC Parquet Files] --> B[Python Ingestion]
    B --> C[GCS Bronze Layer]
    C --> D[Apache Spark Processing]
    D --> E[GCS Silver Layer]
    E --> F[BigQuery Warehouse]
    F --> G[dbt Staging Models]
    G --> H[Dimensions and Fact Table]
    H --> I[Business and Operations Marts]
    I --> J[Power BI Reports]

    K[Apache Airflow] -.-> B
    K -.-> D
    K -.-> F
    K -.-> G

    L[Terraform] -.-> C
    L -.-> E
    L -.-> F

    M[Automated Quality Validation] -.-> D
    M -.-> F
    M -.-> I
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Automated ingestion and operational utilities |
| SQL | Data transformation and analytical queries |
| Google Cloud Storage | Bronze and Silver data lake |
| Apache Spark | Distributed processing and data quality |
| Google BigQuery | Cloud data warehouse |
| dbt Core | Dimensional modeling and analytical transformations |
| Apache Airflow | Controlled workflow orchestration |
| PostgreSQL | Airflow metadata database |
| Terraform | Infrastructure as code |
| Docker | Containerized execution |
| pytest | Automated Python testing |
| GitHub Actions | Continuous integration configuration |
| Power BI | Business intelligence and reporting |

## Data Engineering Pipeline

### Bronze Layer

The ingestion layer discovers, downloads and validates monthly
NYC TLC source files before storing them in Google Cloud Storage.

Key capabilities include:

- Source file discovery
- Incremental monthly ingestion
- File integrity checks
- Manifest-based tracking
- Duplicate ingestion prevention
- Error handling and logging

### Silver Layer

Apache Spark processes the Bronze datasets into structured
and validated analytical records.

Key capabilities include:

- Schema standardization
- Data type enforcement
- Data quality classification
- Metric eligibility rules
- Trip duration and distance calculations
- Source lineage preservation
- Partitioned Parquet output

Flagged records are retained for transparency rather than
automatically discarded. Metric eligibility rules determine
which values can contribute to individual business metrics.

### BigQuery Warehouse

The warehouse contains the complete historical dataset of
41,169,146 records.

Engineering features include:

- Date-based partitioning
- Clustering
- Required partition filters
- Staging tables
- Publication audit records
- Transactional warehouse publication
- Source-to-target record reconciliation

### Gold Layer

dbt transforms warehouse data into business-ready analytical
models using staging, intermediate and mart layers.

## Dimensional Data Model

| Model | Description |
|---|---|
| dim_date | Calendar and reporting attributes |
| dim_locations | Taxi zone and borough information |
| dim_payment | Payment method classifications |
| fct_taxi_trips | Trip-level analytical fact table |

The fact table preserves the original trip record grain and
uses date partitioning and incremental insert-overwrite
processing.

### Analytical Marts

| Model | Purpose |
|---|---|
| mart_daily_revenue | Daily trip and financial metrics |
| mart_monthly_revenue | Monthly trends and growth metrics |
| mart_location_performance | Pickup zone and borough analysis |
| mart_trip_performance | Hour, payment and distance analysis |
| mart_data_quality | Monthly quality and eligibility metrics |
| mart_pipeline_health | Warehouse publication completeness |

## Workflow Orchestration

Apache Airflow 3.1 runs in a local Docker Compose environment
with PostgreSQL and LocalExecutor.

The DAG implements the following task dependencies:

```mermaid
flowchart TD
    A[Start] --> B[Prepare Parameters]
    B --> C[Ingest Source Data]
    C --> D[Process Silver Data]
    D --> E[Warehouse Staging]
    E --> F[Warehouse Publication]
    F --> G[Transform Analytics]
    G --> H[Validate Analytics]
    H --> I[Finish]
```

The current DAG is designed for manually triggered,
controlled historical replay of December 2024.

The analytical replay window covers December 12-18, 2024.

Execution authorization is disabled by default.
Warehouse staging and publication commands remain in their
non-apply modes within the current DAG.

The orchestration implementation demonstrates task dependencies,
parameter passing, containerized execution and validation.
It is not a continuously scheduled production deployment.

## Data Quality and Validation

The project uses automated Python tests, dbt tests,
warehouse reconciliation and partition-aware historical
validation.

| Validation metric | Result |
|---|---:|
| Historical records validated | 41,169,146 |
| Historical validation batches | 61 |
| Historical dates covered | 376 |
| Historical validation queries | 123 |
| Defined historical quality check failures | 0 |
| Warehouse-to-fact partition count mismatches | 0 |
| Healthy publication months | 12 |
| Python analytics tests passed | 603 |
| dbt tests passed | 58 |

The complete warehouse contains 56 records with pickup dates
outside the 2024 reporting period. These records are preserved
in the warehouse and fact table but excluded from the 2024
business reports.

A successful quality validation does not mean every source
record is anomaly-free. Flagged records remain visible and
are handled through explicit metric eligibility rules.

## Power BI Reports

The Power BI report contains four analytical pages connected
to the business and operational datasets.

### 1. Executive Overview

Annual KPIs, monthly trip volume, recorded trip charges,
fare amounts and recorded tips.

![Executive Overview](dashboards/01_executive_overview.png)

### 2. Geographic Analysis

Trip demand and recorded charges by borough and pickup zone.

![Geographic Analysis](dashboards/02_geographic_analysis.png)

### 3. Trip Performance

Hourly demand, time bands, payment methods and distance
categories.

![Trip Performance](dashboards/03_trip_performance.png)

### 4. Data Quality and Pipeline Health

Accepted and flagged records, monthly acceptance trends,
publication reconciliation and pipeline health indicators.

![Data Quality and Pipeline Health](dashboards/04_data_quality_pipeline_health.png)

## Key Business Insights

### Geographic Demand

- Manhattan accounts for approximately 88.42% of reported trips.
- JFK Airport is the highest-volume individual pickup zone.
- JFK and LaGuardia together account for approximately
  $238.38 million in recorded trip charges.

### Seasonal Patterns

- October records the highest monthly trip volume,
  with approximately 3.83 million trips.
- October also records the highest monthly trip charges,
  at approximately $108.99 million.
- September records approximately 21.95% month-over-month
  growth in trip volume.

### Trip Performance

- The busiest pickup hour is 18:00.
- Credit card payments account for approximately 73.97%
  of reported trips.
- Midday has the largest total trip volume across the
  defined time bands.

### Data Quality

- Approximately 86.09% of analytical records are accepted.
- Approximately 13.91% are flagged.
- All 12 source months have successful and reconciled
  warehouse publications.
- Expected and published warehouse record counts match.

## Repository Structure

| Directory | Purpose |
|---|---|
| ingestion/ | Source extraction and ingestion |
| processing/ | Apache Spark processing and quality rules |
| warehouse/ | BigQuery loading and publication |
| dbt/ | Analytical models, macros and tests |
| orchestration/ | Airflow DAG and Docker configuration |
| terraform/ | Cloud infrastructure configuration |
| tests/ | Automated testing |
| config/ | Project configuration |
| scripts/ | Operational and validation utilities |
| docs/ | Technical documentation |
| dashboards/ | Power BI report and screenshots |
| .github/workflows/ | Continuous integration workflows |

## Security and Cost Management

- Local credentials and environment files are excluded
  from version control.
- Cloud authentication uses Application Default Credentials.
- BigQuery tables use partitioning and clustering.
- Analytical queries use bounded date ranges.
- Historical validation uses dry-run estimates and
  explicit query budgets.
- Raw datasets, generated reports and temporary files
  are excluded from the repository.

## Reproduction Overview

The project requires Python, Docker, Google Cloud access,
Terraform, Apache Spark, dbt and Power BI Desktop.

The general reproduction sequence is:

1. Clone the repository.
2. Configure Google Cloud authentication and infrastructure.
3. Configure local environment variables.
4. Install the pipeline and dbt dependencies in separate
   Python environments.
5. Ingest monthly source files into the Bronze layer.
6. Process the Silver datasets using Apache Spark.
7. Load and publish the BigQuery warehouse tables.
8. Build the dbt dimensions, fact table and analytical marts.
9. Execute data quality tests and reconciliation.
10. Configure and run the controlled Airflow workflow.
11. Open the Power BI report and configure data access.

Cloud execution may incur charges. Review configuration,
credentials, query limits and execution parameters before
running the pipeline.

## Project Limitations

- The analytical reporting scope is limited to 2024
  Yellow Taxi data.
- The project uses historical batch processing rather
  than real-time streaming.
- Airflow is configured for controlled historical replay,
  not continuous production scheduling.
- Recorded trip charges do not represent net driver earnings.
- Cash tips are not comprehensively captured in the source.
- Flagged records are retained and evaluated using
  metric-specific eligibility rules.
- Publication health reflects recorded warehouse publication
  outcomes, not every possible upstream failure.
- Reproduction requires environment-specific cloud
  configuration and authentication.

## Author

**Timothy Opaluwa**

Data Engineering | Python | SQL | Cloud Computing |
Distributed Data Processing | Data Analytics


## Additional Documentation

[Environment Configuration Guide](docs/configuration.md)
