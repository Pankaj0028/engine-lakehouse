# Engine Sensor Data Lakehouse Pipeline
**PySpark · Airflow · PostgreSQL · Docker · Parquet** - batch ETL/ELT for NASA C-MAPSS turbofan engine sensor data.

```
landing/*.txt ─ingest─▶ RAW (parquet, immutable) ─validate─▶ CLEAN (parquet)
                                                      └────▶ QUARANTINE (rejected rows + reasons)
CLEAN ─transform─▶ CURATED (fact + dims + ML features + aggregates) ─DQ checks─▶ reports/*.json|md
CURATED ─load─▶ PostgreSQL star schema (dwh.*)         Airflow runs all of it daily (@daily)
```

## Project layout
| Path | Purpose |
|---|---|
| `src/ingest.py` | Landing → RAW (+source_file, batch_id, ingestion_ts, row_id) |
| `src/validate.py` | Schema (field count, types, nulls), range validation, de-dup → CLEAN / QUARANTINE |
| `src/transform.py` | RUL, life stage, rolling features, star schema in CURATED |
| `src/quality_checks.py` | 11 automated checks + JSON/Markdown report; fails the DAG on critical issues |
| `src/load_warehouse.py` | Parquet → PostgreSQL (`COPY`, single transaction, full refresh) |
| `src/lineage.py` | Lineage log (`_metadata/lineage.jsonl`) + generates `docs/data_dictionary.md`, `docs/lineage.md` |
| `src/rules.py` | One place for schema, ranges, sensor metadata |
| `src/generate_sample_data.py` | Synthetic C-MAPSS-format data (with injected bad rows) |
| `dags/engine_pipeline_dag.py` | Airflow DAG |
| `sql/init_warehouse.sql` | Star schema DDL + analyst views |
| `tests/` | pytest (rules, generator, Spark validation) |

## Step-by-step: run with Docker + Airflow (recommended)
1. Install Docker Desktop (give it ≥ 6 GB RAM).
2. `cd engine-lakehouse`. On Linux set your UID: `echo "AIRFLOW_UID=$(id -u)" > .env` and `chmod -R 777 data docs`.
3. (Optional) Real data: download **C-MAPSS "Turbofan Engine Degradation Simulation"** from the NASA Prognostics Data Repository, copy `train_FD001.txt` into `data/landing/`, and set `GENERATE_SAMPLE_DATA: "false"` in `docker-compose.yml`. Otherwise sample data is generated automatically.
4. Build and start: `docker compose up --build -d` (first build takes a few minutes).
5. Open **http://localhost:8080** (user `admin`, password `admin`).
6. Un-pause the DAG `engine_sensor_lakehouse` and click **Trigger DAG**. Tasks: prepare data → check landing → ingest → validate → transform → DQ checks → load Postgres → publish docs.
7. Inspect outputs:
   - Parquet lake: `data/lake/{raw,clean,quarantine,curated}`
   - Quality report: `data/lake/reports/dq_report_<date>.md` (and `.json`)
   - Lineage & dictionary: `data/lake/_metadata/lineage.jsonl`, `docs/*.md`
8. Query the warehouse (host port 5433):
   ```
   docker compose exec warehouse-db psql -U warehouse -d warehouse
   SELECT * FROM dwh.vw_latest_engine_status ORDER BY rul LIMIT 10;
   SELECT life_stage, count(*), round(avg(sensor_3)::numeric,1) FROM dwh.vw_engine_health GROUP BY 1;
   SELECT severity, passed, count(*) FROM dwh.dq_check_result GROUP BY 1,2;
   ```
9. Stop: `docker compose down` (add `-v` to delete DB volumes).

## Step-by-step: run locally without Docker
1. Install Python 3.10+ and **Java 11 or 17**; `python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`.
2. Skip the DB: `SKIP_LOAD=true ./scripts/run_local.sh` - or start only the warehouse (`docker compose up -d warehouse-db`) and run `./scripts/run_local.sh` to load Postgres on `localhost:5433`.
3. Tests: `pytest -q tests`.

## Design notes (good interview talking points)
- **Layers**: raw (as-is, replayable) → clean (typed, validated) → quarantine (nothing silently dropped) → curated (business-ready).
- **Validation**: schema (field count, numeric types), completeness (nulls), range checks, duplicate keys; each rejection carries a reason code.
- **Idempotency**: partition overwrite per `batch_date`; curated is rebuilt from clean (latest batch wins per `unit_id, cycle`); the warehouse load is a transactional full refresh.
- **Data quality gate**: DQ checks run before the load; critical failures stop the DAG. Results are also stored in `dwh.dq_check_result`.
- **Data product**: documented dictionary, lineage, DQ report, star schema, ready-to-use ML feature table (`curated/ml_features_engine_cycle`) and SQL views.
- **Limitations**: RUL assumes run-to-failure training data; ranges are FD001-specific; full-refresh load (switch to upserts/partitions for large volumes); Spark runs in local mode.

## Resume bullets (matches your project)
- Built a batch ETL/ELT pipeline for NASA C-MAPSS engine sensor data using PySpark, with ingestion, schema/range validation, quarantine of bad records and a raw/clean/curated Parquet lake feeding a PostgreSQL star schema, orchestrated daily with Airflow in Docker.
- Implemented 11 automated data quality checks (reconciliation, completeness, uniqueness, ranges, referential integrity, freshness), a quality report, and generated metadata/lineage docs so analysts can reuse the curated data as a data product.
