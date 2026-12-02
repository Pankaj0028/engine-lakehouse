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
| 2026-12-02T09:06:12.249268Z | load_warehouse | 2026-12-02 | `{"dim_engine": 100, "dim_sensor": 21, "dim_date": 1, "fact_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-02T10:20:16.539328Z | quality_checks | 2026-12-02 | `{"raw_rows": 22493, "clean_rows": 22361, "quarantined_rows": 132, "curated_fact_rows": 22361, "checks": 11, "critical_failures": 0, "warnings": 0, "status": "PASSED"}` |
| 2026-12-02T10:27:50.109333Z | ingest | 2026-12-02 | `{"rows": 22493, "files": 1}` |
| 2026-12-02T10:30:57.004556Z | validate | 2026-12-02 | `{"rows_in": 22493, "rows_clean": 22361, "rows_quarantined": 132, "reasons": {"RANGE:sensor_19": 5, "NULL:sensor_10": 1, "SCHEMA_FIELD_COUNT": 20, "RANGE:sensor_18": 5, "NULL:sensor_3": 1, "NULL:sensor_18": 1, "NULL:sensor_4": 1, "RANGE:sensor_14": 3, "RANGE:sensor_4": 4, "NULL:sensor_2": 1, "NULL:sensor_17": 2, "RANGE:sensor_7": 3, "RANGE:sensor_11": 5, "NULL:sensor_21": 1, "RANGE:sensor_3": 5, "RANGE:sensor_9": 6, "RANGE:sensor_21": 6, "RANGE:sensor_16": 1, "NULL:sensor_15": 1, "NULL:sensor_9": 1, "NULL:sensor_19": 3, "RANGE:sensor_20": 4, "RANGE:sensor_10": 3, "NULL:sensor_14": 1, "RANGE:sensor_13": 5, "NULL:sensor_6": 2, "RANGE:sensor_12": 3, "RANGE:sensor_1": 5, "NULL:sensor_16": 1, "RANGE:sensor_17": 4, "RANGE:sensor_6": 3, "NULL:sensor_1": 2, "NULL:sensor_12": 2, "NULL:sensor_13": 2, "RANGE:sensor_2": 1, "NULL:sensor_20": 2, "RANGE:sensor_5": 1, "NULL:sensor_7": 1, "RANGE:sensor_8": 2, "DUPLICATE_KEY": 12}}` |
| 2026-12-02T10:32:04.167274Z | transform | 2026-12-02 | `{"fact_engine_cycle": 22361, "dim_engine": 100, "dim_date": 1, "dim_sensor": 21, "ml_features_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-02T10:32:55.586025Z | quality_checks | 2026-12-02 | `{"raw_rows": 22493, "clean_rows": 22361, "quarantined_rows": 132, "curated_fact_rows": 22361, "checks": 11, "critical_failures": 0, "warnings": 0, "status": "PASSED"}` |
| 2026-12-02T10:33:05.561289Z | load_warehouse | 2026-12-02 | `{"dim_engine": 100, "dim_sensor": 21, "dim_date": 1, "fact_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-02T14:16:45.423554Z | ingest | 2026-12-02 | `{"rows": 22493, "files": 1}` |
| 2026-12-02T14:19:49.334989Z | validate | 2026-12-02 | `{"rows_in": 22493, "rows_clean": 22361, "rows_quarantined": 132, "reasons": {"RANGE:sensor_19": 5, "NULL:sensor_10": 1, "SCHEMA_FIELD_COUNT": 20, "RANGE:sensor_18": 5, "NULL:sensor_3": 1, "NULL:sensor_18": 1, "NULL:sensor_4": 1, "RANGE:sensor_14": 3, "RANGE:sensor_4": 4, "NULL:sensor_2": 1, "NULL:sensor_17": 2, "RANGE:sensor_7": 3, "RANGE:sensor_11": 5, "NULL:sensor_21": 1, "RANGE:sensor_3": 5, "RANGE:sensor_9": 6, "RANGE:sensor_21": 6, "RANGE:sensor_16": 1, "NULL:sensor_15": 1, "NULL:sensor_9": 1, "NULL:sensor_19": 3, "RANGE:sensor_20": 4, "RANGE:sensor_10": 3, "NULL:sensor_14": 1, "RANGE:sensor_13": 5, "NULL:sensor_6": 2, "RANGE:sensor_12": 3, "RANGE:sensor_1": 5, "NULL:sensor_16": 1, "RANGE:sensor_17": 4, "RANGE:sensor_6": 3, "NULL:sensor_1": 2, "NULL:sensor_12": 2, "NULL:sensor_13": 2, "RANGE:sensor_2": 1, "NULL:sensor_20": 2, "RANGE:sensor_5": 1, "NULL:sensor_7": 1, "RANGE:sensor_8": 2, "DUPLICATE_KEY": 12}}` |
| 2026-12-02T14:20:56.766503Z | transform | 2026-12-02 | `{"fact_engine_cycle": 22361, "dim_engine": 100, "dim_date": 1, "dim_sensor": 21, "ml_features_engine_cycle": 22361, "agg_engine_summary": 100}` |
| 2026-12-02T14:21:45.116368Z | quality_checks | 2026-12-02 | `{"raw_rows": 22493, "clean_rows": 22361, "quarantined_rows": 132, "curated_fact_rows": 22361, "checks": 11, "critical_failures": 0, "warnings": 0, "status": "PASSED"}` |
| 2026-12-02T14:21:52.326470Z | load_warehouse | 2026-12-02 | `{"dim_engine": 100, "dim_sensor": 21, "dim_date": 1, "fact_engine_cycle": 22361, "agg_engine_summary": 100}` |
