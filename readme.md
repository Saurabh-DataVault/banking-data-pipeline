# GCP Banking Data Pipeline

A hands-on Google Cloud Platform (GCP) data engineering project that demonstrates an automated banking data ingestion workflow using Python, Google Cloud Storage, BigQuery and Cloud Composer.

## Project Overview

This project implements a cloud-based batch data pipeline for ingesting and processing exchange-rate data.

The pipeline receives CSV files in Google Cloud Storage (GCS), extracts reporting metadata, maintains control and audit records in BigQuery, and loads transformed exchange-rate records into a staging table.

The project is being developed incrementally, following practical data engineering design principles.

## Architecture

```mermaid
flowchart TD
    A[Exchange Rate CSV] --> B[Google Cloud Storage]
    B --> C[Cloud Composer / Airflow]
    C --> D[Extract Reporting Date]
    D --> E[Generate Control Metadata]
    E --> F[BigQuery Control Table]
    F --> G[Python Ingestion]
    G --> H[Data Transformation]
    H --> I[Temporary BigQuery Table]
    I --> J[Staging Table]
    G --> K[Audit Event Log]
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and transformation |
| Google Cloud Storage | Raw file landing zone |
| BigQuery | Data storage and processing |
| Cloud Composer | Workflow orchestration using Apache Airflow |
| SQL | Data loading and validation |
| Git & GitHub | Version control |

## Current Implementation

### 1. Cloud Storage – Data Landing

- Raw exchange-rate CSV files are stored in GCS.
- Files follow a date-based naming convention.

Example:

`ExchangeRate20261130.csv`

### 2. Python Ingestion

The Python ingestion module performs:

- File retrieval from GCS.
- CSV header validation.
- Source date parsing.
- Currency-level transformation.
- Loading records into a temporary BigQuery table.
- Replacing existing staging records for the same reporting date and MKZ.
- Writing successful ingestion events into the audit table.

Currently supported currencies:

USD, JPY, CZK, DKK, GBP, HUF and INR.

### 3. BigQuery – Data Management

The project uses separate datasets for different pipeline responsibilities.

| Dataset | Purpose |
|---|---|
| bnk_metadata | Pipeline control metadata |
| bnk_audit | Pipeline execution audit logs |
| bnk_staging | Incoming transformed data |
| bnk_transform | Future transformation layer |
| bnk_reporting | Future reporting layer |
| bnk_reference | Reference data |

### 4. Control Table Logic

The pipeline dynamically derives reporting metadata from the uploaded filename.

| Business Rule | Logic |
|---|---|
| Reporting date | Extracted from filename |
| Adhoc run flag | N for calendar month-end, otherwise Y |
| Mode | MONTHLY for month-end, otherwise DAILY |
| Row indicator | GENERIC_ROW |
| MKZ | 003 (currently configured) |
| Month-end file LWD | Last weekday on or before reporting date |
| Run timestamp | Current UTC timestamp |

Weekends are currently excluded from the LWD calculation. Bank holidays will be incorporated in a future enhancement.

### 5. Audit Logging

Each successful ingestion writes an event into:

`bnk_audit.t_bnk_event_log_table`

The audit record captures:
- Feed name
- Feed type
- Source GCS location
- Feed status
- Reporting date
- MKZ
- Adhoc run indicator
- Creation timestamp

## Repository Structure

```text
banking-data-pipeline/
│
├── config/
│   ├── __init__.py
│   └── config.py
│
├── dags/
│   └── banking_exchange_rate_dag.py
│
├── ingestion/
│   ├── __init__.py
│   └── exchange_rate_ingestion.py
│
├── .gitignore
├── readme.md
└── requirements.txt
```

## Running the Ingestion Locally

### Prerequisites

- Python 3
- Google Cloud CLI
- GCP project with required APIs enabled
- Access to the configured GCS bucket and BigQuery datasets
- Google Cloud Application Default Credentials

### Install dependencies

```bash
pip install -r requirements.txt
```

### Authenticate

```bash
gcloud auth application-default login
```

### Execute ingestion

```bash
python -m ingestion.exchange_rate_ingestion \
  --reporting-date 2026-11-30 \
  --mkz 003 \
  --file-name raw/currency_rate/ExchangeRate20261130.csv \
  --adhoc-run N
```

Note: The local ingestion command uses explicit parameters. The Composer DAG derives reporting metadata from the filename and passes the required values to the ingestion module.

## Current Project Status

- [x] GCS bucket and raw landing structure
- [x] BigQuery datasets and metadata tables
- [x] Python-based exchange-rate ingestion
- [x] CSV validation and transformation
- [x] Temporary BigQuery table loading
- [x] Staging table overwrite logic
- [x] Audit event logging
- [x] Cloud Composer environment setup
- [x] Airflow DAG deployment and execution
- [x] Dynamic filename handling
- [x] Monthly and daily reporting-date logic
- [x] Dynamic control-table population
- [ ] Automatic GCS event-driven DAG triggering
- [ ] Cloud Run Function integration
- [ ] Duplicate event handling
- [ ] Bank holiday calendar integration
- [ ] Additional banking data feeds
- [ ] Data quality and reconciliation framework

## Future Enhancements

1. Implement event-driven orchestration using GCS, Pub/Sub and Cloud Run.
2. Add duplicate event protection and failure handling.
3. Introduce bank holiday-aware business calendar logic.
4. Extend the pipeline to support additional banking feeds.
5. Develop transformation and reporting layers.
6. Add automated data quality checks and reconciliation.

## Disclaimer

This is a personal learning and portfolio project built using synthetic/sample exchange-rate data. It does not contain confidential banking data or production banking integrations.