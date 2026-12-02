# Engine Sensor Data Lakehouse Pipeline

**PySpark Â· Apache Airflow Â· PostgreSQL Â· Docker Â· Parquet**

An end-to-end batch data engineering project that ingests, validates, transforms, and analyzes turbofan engine sensor data.

The project demonstrates a layered data lakehouse architecture using PySpark, Apache Airflow, and PostgreSQL. It includes automated data-quality validation, quarantine management, dimensional data modeling, and workflow orchestration.

The pipeline uses Synthetic FD001-style turbofan engine sensor data to demonstrate an industrial predictive-maintenance data engineering use case.

---

## Architecture

```text
                 SOURCE DATA
              Engine Sensor Files
                      |
                      v
                LANDING ZONE
                 Raw TXT Files
                      |
                      v
                  INGESTION
                   PySpark
                      |
                      v
                  RAW LAYER
               Batch-partitioned Parquet
                      |
                      v
                  VALIDATION
                      |
               +------+------+
               |             |
               v             v
           CLEAN LAYER    QUARANTINE
            Parquet     Rejected Records
               |
               v
           TRANSFORMATION
               |
               v
           CURATED LAYER
               |
        +------+------+------+
        |             |       |
        v             v       v
    Fact Table   Dimensions Aggregates
        |             |       |
        +-------------+-------+
                      |
                      v
              DATA QUALITY CHECKS
                      |
                      v
                  DQ REPORTS
                   JSON / MD
                      |
                      v
               POSTGRESQL DWH
                 Star Schema
                      |
                      v
                ANALYTICS READY

        Apache Airflow orchestrates the pipeline
```

---

## Verified Pipeline Results

The pipeline was successfully executed using Docker, Apache Airflow, PySpark, and PostgreSQL.

| Metric | Verified result |
|---|---:|
| Curated fact records | 22,361 |
| Engines processed | 100 |
| Sensor dimensions | 21 |
| Aggregate records | 100 |
| Latest data-quality checks | 11/11 passed |
| Automated Python tests | 4/4 passed |
| Unexplained missing engine cycles | 0 |
| Quarantine rate | 0.587% |
| Latest Airflow tasks | 8/8 succeeded |

**Latest verified pipeline status:** All eight Airflow tasks completed successfully.

*These results are from the sample-data execution on December 2, 2026. Results may vary with different input datasets.*

---

## Technology Stack

| Category | Technologies |
|---|---|
| Programming Language | Python |
| Data Processing | Apache Spark, PySpark |
| Workflow Orchestration | Apache Airflow |
| Database | PostgreSQL |
| Storage Format | Apache Parquet |
| Infrastructure | Docker, Docker Compose |
| Architecture | Data Lakehouse, Dimensional Modeling |
| Testing | Pytest |
| Version Control | Git, GitHub |
| CI Configuration | GitHub Actions |

---

## Project Structure

```text
engine-lakehouse/
â”‚
â”œâ”€â”€ .github/
â”‚   â””â”€â”€ workflows/
â”‚       â”œâ”€â”€ ci.yml
â”‚       â””â”€â”€ tests.yml
â”‚
â”œâ”€â”€ dags/
â”‚   â””â”€â”€ engine_pipeline_dag.py
â”‚
â”œâ”€â”€ docs/
â”‚   â”œâ”€â”€ architecture.md
â”‚   â”œâ”€â”€ data_dictionary.md
â”‚   â””â”€â”€ lineage.md
â”‚
â”œâ”€â”€ scripts/
â”‚   â””â”€â”€ run_local.sh
â”‚
â”œâ”€â”€ sql/
â”‚   â””â”€â”€ init_warehouse.sql
â”‚
â”œâ”€â”€ src/
â”‚   â”œâ”€â”€ common.py
â”‚   â”œâ”€â”€ generate_sample_data.py
â”‚   â”œâ”€â”€ ingest.py
â”‚   â”œâ”€â”€ lineage.py
â”‚   â”œâ”€â”€ load_warehouse.py
â”‚   â”œâ”€â”€ quality_checks.py
â”‚   â”œâ”€â”€ rules.py
â”‚   â”œâ”€â”€ transform.py
â”‚   â””â”€â”€ validate.py
â”‚
â”œâ”€â”€ tests/
â”‚   â”œâ”€â”€ conftest.py
â”‚   â”œâ”€â”€ test_rules_and_generator.py
â”‚   â”œâ”€â”€ test_transform_lifecycle.py
â”‚   â””â”€â”€ test_validate_spark.py
â”‚
â”œâ”€â”€ .env.example
â”œâ”€â”€ .gitignore
â”œâ”€â”€ Dockerfile
â”œâ”€â”€ docker-compose.yml
â”œâ”€â”€ requirements.txt
â””â”€â”€ README.md
```

---

## Key Features

### 1. Data Ingestion

- Ingests engine sensor data from landing-zone text files.
- Uses PySpark for data processing.
- Stores raw records in Parquet format.
- Maintains the raw layer separately from processed datasets.

### 2. Data Validation

- Validates incoming sensor records.
- Checks required fields and data types.
- Applies configurable validation rules.
- Separates invalid records into a quarantine layer.
- Preserves rejected records and their rejection reasons.

### 3. Data Transformation

- Transforms validated records into curated datasets.
- Extracts engine lifecycle metadata.
- Builds fact and dimension datasets.
- Generates engine-level aggregate information.
- Prepares machine-learning-related features.

### 4. Data Quality Monitoring

The pipeline implements 11 automated data-quality checks covering:

- Required-field completeness.
- Duplicate reading identification.
- Sensor value range validation.
- Engine and date referential integrity.
- Engine-cycle continuity.
- Quarantine-rate monitoring.
- Data freshness validation.
- Remaining Useful Life (RUL) validation.
- Curated dataset availability.

Quality results are stored in PostgreSQL and published as JSON and Markdown reports.

Critical data-quality failures prevent the pipeline from completing successfully.

### 5. Data Warehouse

- Loads curated datasets into PostgreSQL.
- Implements a dimensional star-schema design.
- Maintains fact and dimension tables.
- Provides analytical views for engine health and latest engine status.
- Stores pipeline execution and data-quality information.

### 6. Workflow Orchestration

Apache Airflow orchestrates the end-to-end pipeline through eight tasks:

1. Prepare sample data if missing.
2. Check the landing zone.
3. Ingest raw data.
4. Validate and separate clean and rejected records.
5. Transform data into curated datasets.
6. Execute data-quality checks.
7. Load the PostgreSQL star schema.
8. Publish metadata documentation.

---

## Data Warehouse Design

The warehouse uses the PostgreSQL `dwh` schema.

### Dimension Tables

| Table | Description |
|---|---|
| `dwh.dim_engine` | Engine lifecycle information |
| `dwh.dim_sensor` | Sensor metadata |
| `dwh.dim_date` | Date dimension |

### Fact and Aggregate Tables

| Table | Description |
|---|---|
| `dwh.fact_engine_cycle` | Curated engine-cycle sensor records |
| `dwh.agg_engine_summary` | Engine-level summary metrics |

### Monitoring Tables

| Table | Description |
|---|---|
| `dwh.dq_check_result` | Data-quality execution results |
| `dwh.pipeline_run_log` | Pipeline execution metadata |

### Analytical Views

- `dwh.vw_engine_health`
- `dwh.vw_latest_engine_status`

---

## Getting Started

### Prerequisites

Install the following software:

- Windows 10/11 or Linux
- Docker Desktop
- Git
- At least 6 GB RAM available for Docker is recommended

Docker-based execution uses the dependencies configured in the project containers.

### 1. Clone the Repository

```powershell
git clone https://github.com/Pankaj0028/engine-lakehouse.git
```


### 2. Navigate to the Project

```powershell
cd engine-lakehouse
```

### 3. Configure Environment Variables

Inspect the example environment file:

```powershell
Get-Content .\.env.example
```

Create a local environment file if required:

```powershell
Copy-Item .\.env.example .\.env
```

Review the environment variables and update them according to your configuration.

Never commit `.env` files, credentials, or database passwords to GitHub.

### 4. Start Docker Services

Make sure Docker Desktop is running.

```powershell
docker compose up --build -d
```

Check the container status:

```powershell
docker compose ps
```

### 5. Open Apache Airflow

Open:

http://localhost:8080

Log in using the credentials configured for your Airflow environment.

Locate the DAG:

```text
engine_sensor_lakehouse
```

Unpause the DAG if necessary and trigger a run.

### 6. Monitor Pipeline Execution

Use the Airflow Graph or Grid view to monitor task execution.

To inspect scheduler logs:

```powershell
docker compose logs --tail=100 airflow-scheduler
```

To inspect webserver logs:

```powershell
docker compose logs --tail=100 airflow-webserver
```

### 7. Inspect the Data Lake

The pipeline uses the following lake directory structure inside the Airflow container:

```text
/opt/airflow/data/lake/
â”‚
â”œâ”€â”€ landing/
â”œâ”€â”€ raw/
â”œâ”€â”€ clean/
â”œâ”€â”€ quarantine/
â”œâ”€â”€ curated/
â””â”€â”€ reports/
```

The generated files depend on the input dataset and pipeline execution.

### 8. Connect to PostgreSQL

From PowerShell:

```powershell
docker compose exec warehouse-db psql -U warehouse -d warehouse
```

At the PostgreSQL prompt, list warehouse tables:

```sql
\dt dwh.*
```

Check curated fact records:

```sql
SELECT COUNT(*)
FROM dwh.fact_engine_cycle;
```

Check the number of engines:

```sql
SELECT COUNT(*)
FROM dwh.dim_engine;
```

Inspect recent data-quality results:

```sql
SELECT
    check_name,
    status,
    observed_value,
    threshold_value
FROM dwh.dq_check_result
ORDER BY executed_at DESC
LIMIT 20;
```

Exit PostgreSQL:

```sql
\q
```

### 9. Stop Docker Services

From PowerShell:

```powershell
docker compose down
```

To remove containers and their volumes:

```powershell
docker compose down -v
```

**Warning:** The `-v` option removes Docker volumes and can delete persisted database data.

---

## Running Tests

Activate your Python virtual environment in PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Run the complete test suite:

```powershell
python -m pytest -v
```

The currently verified test suite contains four tests covering:

- Data generation and validation rules.
- Data validation and rejected-record handling.
- Engine lifecycle metadata extraction.

---

## Design Decisions

### Layered Data Architecture

Separating raw, clean, quarantine, and curated datasets makes the pipeline easier to debug, audit, and maintain.

### Quarantine Management

Invalid records are preserved with rejection reasons instead of being silently discarded.

### Lifecycle Metadata

Engine lifecycle metadata accounts for valid engine-cycle identifiers even when a sensor record is rejected. This helps distinguish documented quarantined cycles from unexplained missing cycles.

### Data Quality Gate

Automated quality checks validate curated data before the pipeline completes.

### Dimensional Modeling

Fact and dimension tables provide a structured foundation for analytical queries.

### Repeatable Batch Processing

The pipeline is designed to support repeatable batch execution and controlled warehouse loading.

---

## Current Scope and Limitations

- This is a batch-processing pipeline, not a real-time streaming system.
- Synthetic sample data can be generated for demonstration.
- Original NASA C-MAPSS data has not yet been tested end-to-end; compatibility must be validated before using it.
- Validation rules are configured for the supported dataset format.
- The project demonstrates data preparation and RUL-related feature handling; it does not claim a validated production predictive-maintenance model.
- The current deployment uses a local Docker environment rather than a production cloud platform.

---

## Future Improvements

- Integrate cloud object storage such as AWS S3.
- Add a cloud data warehouse.
- Develop a machine-learning training and evaluation pipeline.
- Integrate MLflow for experiment tracking.
- Build monitoring and analytics dashboards.
- Improve CI/CD automation using GitHub Actions.
- Add more comprehensive integration and failure-recovery tests.

---

## Resume Project Description

**Engine Sensor Data Lakehouse Pipeline | Python, PySpark, Apache Airflow, PostgreSQL, Docker**

- Developed an end-to-end batch data engineering pipeline using PySpark and Apache Airflow to ingest, validate, transform, and process engine sensor datasets.
- Implemented layered data storage with raw, clean, quarantine, and curated Parquet datasets.
- Designed a PostgreSQL dimensional warehouse with fact, dimension, aggregate, and analytical view tables.
- Implemented 11 automated data-quality checks covering completeness, duplicates, sensor ranges, referential integrity, lifecycle continuity, and data freshness.
- Verified processing of 22,361 curated records across 100 engines, with all 11 latest quality checks passing.

---

## Author

**Pankaj Gangurde**

Data Engineering | Python | SQL | PySpark | Data Science

- GitHub: https://github.com/Pankaj0028
- LinkedIn: https://linkedin.com/in/pankaj-gangurde-4311412a9

---

*Built as a hands-on data engineering portfolio project.*


