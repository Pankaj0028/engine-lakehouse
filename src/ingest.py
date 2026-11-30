"""Stage 1 - INGEST: copy landed files untouched into the RAW zone (+ metadata)."""
import argparse
import datetime as dt
import sys

from pyspark.sql import functions as F

from common import LANDING, RAW, get_spark
from lineage import record_lineage


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-date", default=dt.date.today().isoformat())
    a = ap.parse_args()

    files = sorted(LANDING.glob("*.txt"))
    if not files:
        sys.exit(f"No .txt files in {LANDING}")
    spark = get_spark("ingest")
    df = (spark.read.text([str(f) for f in files]).withColumnRenamed("value", "raw_line")
          .filter(F.length(F.trim("raw_line")) > 0)
          .withColumn("row_id", F.monotonically_increasing_id())
          .withColumn("source_file", F.input_file_name())
          .withColumn("batch_id", F.lit(a.batch_date))
          .withColumn("ingestion_ts", F.current_timestamp())
          .withColumn("batch_date", F.lit(a.batch_date)))
    df.cache()
    n = df.count()
    df.write.mode("overwrite").partitionBy("batch_date").parquet(str(RAW))   # idempotent per batch
    record_lineage("ingest", files, [RAW], {"rows": n, "files": len(files)}, a.batch_date)
    print(f"[ingest] {n} rows from {len(files)} file(s) -> {RAW} (batch {a.batch_date})")


if __name__ == "__main__":
    main()
