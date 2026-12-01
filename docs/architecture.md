
# Engine Sensor Data Lakehouse Architecture

## Architecture Overview

```mermaid
flowchart TD
    A[NASA C-MAPSS Sensor Data] --> B[Landing Zone]
    B --> C[Apache Airflow Orchestration]
    C --> D[PySpark Ingestion]
    D --> E[RAW Layer - Parquet]
    E --> F[Validation and Data Quality]
    F -->|Valid records| G[CLEAN Layer - Parquet]
    F -->|Rejected records| H[QUARANTINE Layer]
    G --> I[Transformation]
    I --> J[CURATED Layer]
    J --> K[Fact Tables]
    J --> L[Dimension Tables]
    J --> M[ML Features and Aggregates]
    K --> N[PostgreSQL Data Warehouse]
    L --> N
    M --> N
    N --> O[SQL Views and Analytics]
    J --> P[Quality Reports]
    C --> Q[Lineage and Documentation]
```

## Pipeline Layers

| Layer | Description |
|---|---|
| Landing | Incoming raw engine sensor text files |
| RAW | Immutable ingested Parquet data |
| CLEAN | Validated and typed records |
| QUARANTINE | Invalid records with rejection reasons |
| CURATED | Transformed analytical and feature datasets |
| Warehouse | PostgreSQL star schema for analysis |

## Orchestration

Apache Airflow orchestrates the pipeline, including data preparation, ingestion, validation, transformation, data quality checks, warehouse loading, and documentation publishing.
