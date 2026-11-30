"""Stage 5 - LOAD: curated Parquet -> PostgreSQL star schema (full refresh, single transaction)."""
import argparse
import datetime as dt
import io
import json
import os

import pandas as pd
import psycopg2

from common import CURATED, REPORTS, SQL_DIR
from lineage import record_lineage
from rules import AGG_AVG_COLS, FACT_COLUMNS

LOAD_ORDER = ["dim_engine", "dim_sensor", "dim_date", "fact_engine_cycle", "agg_engine_summary"]
COLUMNS = {
    "dim_engine": ["engine_key", "unit_id", "total_cycles", "first_batch_date", "last_batch_date"],
    "dim_sensor": ["sensor_key", "sensor_id", "sensor_name", "symbol", "description", "unit"],
    "dim_date": ["date_key", "full_date", "year", "month", "day", "day_of_week", "is_weekend"],
    "fact_engine_cycle": FACT_COLUMNS,
    "agg_engine_summary": ["engine_key", "total_cycles"] + AGG_AVG_COLS + ["last_batch_date"],
}


def connect():
    return psycopg2.connect(host=os.getenv("WAREHOUSE_HOST", "localhost"),
                            port=int(os.getenv("WAREHOUSE_PORT", "5433")),
                            dbname=os.getenv("WAREHOUSE_DB", "warehouse"),
                            user=os.getenv("WAREHOUSE_USER", "warehouse"),
                            password=os.getenv("WAREHOUSE_PASSWORD", "warehouse"))


def copy_df(cur, table, df, cols):
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep="")
    buf.seek(0)
    cur.copy_expert(f"COPY dwh.{table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv)", buf)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-date", default=dt.date.today().isoformat())
    a = ap.parse_args()
    counts = {}
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute((SQL_DIR / "init_warehouse.sql").read_text())
            cur.execute("TRUNCATE dwh.fact_engine_cycle, dwh.agg_engine_summary, dwh.dim_engine, "
                        "dwh.dim_date, dwh.dim_sensor")
            for t in LOAD_ORDER:
                df = pd.read_parquet(CURATED / t)
                copy_df(cur, t, df, COLUMNS[t])
                counts[t] = len(df)
                cur.execute("INSERT INTO dwh.pipeline_run_log (batch_id, table_name, row_count) VALUES (%s,%s,%s)",
                            (a.batch_date, t, len(df)))
            rep = REPORTS / f"dq_report_{a.batch_date}.json"
            if rep.exists():
                r = json.loads(rep.read_text())
                for c in r["checks"]:
                    cur.execute("INSERT INTO dwh.dq_check_result (batch_id, generated_at, check_name, layer, dimension,"
                                " severity, passed, observed, threshold) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                                (r["batch_id"], r["generated_at"], c["check"], c["layer"], c["dimension"],
                                 c["severity"], c["passed"], str(c["observed"]), str(c["threshold"])))
        # leaving the `with connect()` block commits the transaction
    record_lineage("load_warehouse", [CURATED], ["postgres://dwh"], counts, a.batch_date)
    print("[load] loaded:", counts)


if __name__ == "__main__":
    main()
