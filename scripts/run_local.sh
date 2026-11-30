#!/usr/bin/env bash
# Run the whole pipeline locally (no Airflow/Docker). Needs Java 11/17 + `pip install -r requirements.txt`.
# Loading into PostgreSQL needs the warehouse DB: `docker compose up -d warehouse-db` (port 5433).
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=src
BATCH="${1:-$(date +%F)}"
python src/generate_sample_data.py --if-missing
python src/ingest.py --batch-date "$BATCH"
python src/validate.py --batch-date "$BATCH"
python src/transform.py --batch-date "$BATCH"
python src/quality_checks.py --batch-date "$BATCH"
if [ "${SKIP_LOAD:-false}" != "true" ]; then python src/load_warehouse.py --batch-date "$BATCH"; fi
python src/lineage.py
echo "Done. Report: data/lake/reports/dq_report_${BATCH}.md"
