# Lineage

```mermaid
flowchart LR
  A[landing/*.txt] -->|ingest.py| B[(raw/engine_sensor)]
  B -->|validate.py| C[(clean/engine_readings)]
  B -->|validate.py| Q[(quarantine/engine_readings)]
  C -->|transform.py| D[(curated: fact + dims + features + agg)]
  D -->|quality_checks.py| R[reports/dq_report_*.json/.md]
  D -->|load_warehouse.py| W[(PostgreSQL dwh star schema)]
  R -->|load_warehouse.py| W
```

Runtime lineage (inputs, outputs, row counts per run) is appended to
`data/lake/_metadata/lineage.jsonl` by every stage.

## Latest recorded runs

| ts | stage | batch | metrics |
|---|---|---|---|
| 2026-11-30T12:52:41.487636Z | quality_checks | 2026-11-30 | `{"raw_rows": 22493, "clean_rows": 22361, "quarantined_rows": 132, "curated_fact_rows": 22361, "checks": 11, "critical_failures": 0, "warnings": 1, "status": "PASSED_WITH_WARNINGS"}` |
| 2026-11-30T12:52:48.645852Z | load_warehouse | 2026-11-30 | `{"dim_engine": 100, "dim_sensor": 21, "dim_date": 1, "fact_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-01T04:14:12.441967Z | ingest | 2026-11-30 | `{"rows": 22493, "files": 1}` |
| 2026-12-01T04:17:25.575288Z | validate | 2026-11-30 | `{"rows_in": 22493, "rows_clean": 22361, "rows_quarantined": 132, "reasons": {"RANGE:sensor_19": 5, "NULL:sensor_10": 1, "SCHEMA_FIELD_COUNT": 20, "RANGE:sensor_18": 5, "NULL:sensor_3": 1, "NULL:sensor_18": 1, "NULL:sensor_4": 1, "RANGE:sensor_14": 3, "RANGE:sensor_4": 4, "NULL:sensor_2": 1, "NULL:sensor_17": 2, "RANGE:sensor_7": 3, "RANGE:sensor_11": 5, "NULL:sensor_21": 1, "RANGE:sensor_3": 5, "RANGE:sensor_9": 6, "RANGE:sensor_21": 6, "RANGE:sensor_16": 1, "NULL:sensor_15": 1, "NULL:sensor_9": 1, "NULL:sensor_19": 3, "RANGE:sensor_20": 4, "RANGE:sensor_10": 3, "NULL:sensor_14": 1, "RANGE:sensor_13": 5, "NULL:sensor_6": 2, "RANGE:sensor_12": 3, "RANGE:sensor_1": 5, "NULL:sensor_16": 1, "RANGE:sensor_17": 4, "RANGE:sensor_6": 3, "NULL:sensor_1": 2, "NULL:sensor_12": 2, "NULL:sensor_13": 2, "RANGE:sensor_2": 1, "NULL:sensor_20": 2, "RANGE:sensor_5": 1, "NULL:sensor_7": 1, "RANGE:sensor_8": 2, "DUPLICATE_KEY": 12}}` |
| 2026-12-01T04:18:18.208592Z | transform | 2026-11-30 | `{"fact_engine_cycle": 22361, "dim_engine": 100, "dim_date": 1, "dim_sensor": 21, "ml_features_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-01T04:18:46.144579Z | quality_checks | 2026-11-30 | `{"raw_rows": 22493, "clean_rows": 22361, "quarantined_rows": 132, "curated_fact_rows": 22361, "checks": 11, "critical_failures": 0, "warnings": 1, "status": "PASSED_WITH_WARNINGS"}` |
| 2026-12-01T04:18:52.870548Z | load_warehouse | 2026-11-30 | `{"dim_engine": 100, "dim_sensor": 21, "dim_date": 1, "fact_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-01T09:04:47.693673Z | ingest | 2026-12-01 | `{"rows": 22493, "files": 1}` |
| 2026-12-01T09:09:04.378564Z | validate | 2026-12-01 | `{"rows_in": 22493, "rows_clean": 22361, "rows_quarantined": 132, "reasons": {"RANGE:sensor_19": 5, "NULL:sensor_10": 1, "SCHEMA_FIELD_COUNT": 20, "RANGE:sensor_18": 5, "NULL:sensor_3": 1, "NULL:sensor_18": 1, "NULL:sensor_4": 1, "RANGE:sensor_14": 3, "RANGE:sensor_4": 4, "NULL:sensor_2": 1, "NULL:sensor_17": 2, "RANGE:sensor_7": 3, "RANGE:sensor_11": 5, "NULL:sensor_21": 1, "RANGE:sensor_3": 5, "RANGE:sensor_9": 6, "RANGE:sensor_21": 6, "RANGE:sensor_16": 1, "NULL:sensor_15": 1, "NULL:sensor_9": 1, "NULL:sensor_19": 3, "RANGE:sensor_20": 4, "RANGE:sensor_10": 3, "NULL:sensor_14": 1, "RANGE:sensor_13": 5, "NULL:sensor_6": 2, "RANGE:sensor_12": 3, "RANGE:sensor_1": 5, "NULL:sensor_16": 1, "RANGE:sensor_17": 4, "RANGE:sensor_6": 3, "NULL:sensor_1": 2, "NULL:sensor_12": 2, "NULL:sensor_13": 2, "RANGE:sensor_2": 1, "NULL:sensor_20": 2, "RANGE:sensor_5": 1, "NULL:sensor_7": 1, "RANGE:sensor_8": 2, "DUPLICATE_KEY": 12}}` |
| 2026-12-01T09:10:14.971429Z | transform | 2026-12-01 | `{"fact_engine_cycle": 22361, "dim_engine": 100, "dim_date": 1, "dim_sensor": 21, "ml_features_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-01T09:10:53.422442Z | quality_checks | 2026-12-01 | `{"raw_rows": 22493, "clean_rows": 22361, "quarantined_rows": 132, "curated_fact_rows": 22361, "checks": 11, "critical_failures": 0, "warnings": 1, "status": "PASSED_WITH_WARNINGS"}` |
| 2026-12-01T09:11:02.812674Z | load_warehouse | 2026-12-01 | `{"dim_engine": 100, "dim_sensor": 21, "dim_date": 1, "fact_engine_cycle": 22361, "agg_engine_summary": 100}` |
