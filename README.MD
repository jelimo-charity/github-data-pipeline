# GitHub Data Pipeline

A data engineering project that builds an ETL pipeline using GitHub event data from GH Archive and applies the Medallion Architecture (Bronze, Silver, Gold) for data processing and analytics.

## Project Goals

- Build a real-world ETL pipeline
- Practice SQL and data modeling
- Work with large raw JSON datasets
- Learn Medallion Architecture workflows
- Create analytics-ready datasets

## Tech Stack

- Python
- PostgreSQL
- SQLAlchemy
- Pandas
- Docker *(planned)*
- Airflow *(planned)*
- dbt Core *(planned)*

## Data Source

GH Archive  
https://www.gharchive.org/

## Architecture

### Bronze Layer
Raw GitHub event data stored without modification.

### Silver Layer
Cleaned and transformed event data with standardized formats.

### Gold Layer
Analytics-ready tables for reporting and insights.

## ETL Pipeline

```text
Extract
  ↓
Download GitHub event data from GH Archive

Transform
  ↓
Clean, normalize, and structure the data

Load
  ↓
Store processed data in PostgreSQL
```

## Planned Pipeline

```text
GH Archive
    ↓
Bronze Layer (Raw Data)
    ↓
Silver Layer (Cleaned Data)
    ↓
Gold Layer (Analytics Data)
    ↓
Dashboards & Insights
```

## Planned Features

- Incremental data ingestion
- Event normalization
- SQL analytics
- Automated workflows
- Data quality checks

